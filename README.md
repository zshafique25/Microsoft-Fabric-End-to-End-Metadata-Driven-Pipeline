# Opex Logistics: Unified Freight Intelligence Platform
 
**A metadata-driven data platform on Microsoft Fabric that turns raw freight data into clean, report-ready tables, using the Bronze → Silver → Gold (Medallion) architecture.**
 
> **Status:** Data engineering is complete (batch loading, incremental loading, Bronze, Silver and Gold). The semantic model and the Power BI report come next. See [What's next](#whats-next).
 
<p align="center">
  <img src="docs/Opex_Logistics_Architecture_v2.svg" alt="Opex Logistics architecture: sources, Data Factory ingestion, Bronze, Silver and Gold in a Fabric Lakehouse, then the planned semantic model and Power BI report" width="100%">
</p>
---
 
## Table of contents
- [Opex Logistics: Unified Freight Intelligence Platform](#opex-logistics-unified-freight-intelligence-platform)
  - [](#)
  - [Table of contents](#table-of-contents)
  - [The project in one minute](#the-project-in-one-minute)
  - [The business problem](#the-business-problem)
  - [Architecture](#architecture)
  - [Tech stack](#tech-stack)
  - [Data sources](#data-sources)
  - [Part 1: Loading data into Bronze](#part-1-loading-data-into-bronze)
    - [1.1 Batch loading: the one-time load of history](#11-batch-loading-the-one-time-load-of-history)
    - [1.2 Incremental loading: only the new shipments](#12-incremental-loading-only-the-new-shipments)
    - [1.3 Reference data: dimension files and fuel prices](#13-reference-data-dimension-files-and-fuel-prices)
  - [Part 2: Silver layer (clean and enrich)](#part-2-silver-layer-clean-and-enrich)
  - [Part 3: Gold layer (star schema)](#part-3-gold-layer-star-schema)
  - [Data quality and data protection](#data-quality-and-data-protection)
    - [Validation rules](#validation-rules)
    - [Data protection](#data-protection)
  - [Results of the run](#results-of-the-run)
  - [Lessons learned](#lessons-learned)
  - [How to run the project](#how-to-run-the-project)
  - [What's next](#whats-next)
 
---
 
## The project in one minute
 
Opex Logistics is a freight company. Its shipment data sits in an ERP system, while carrier contracts, lanes and fuel prices are kept in CSV and Excel files. Reports are slow, built by hand, and different teams get different answers.
 
This project builds **one trusted place for all of that data**:
 
|       | What happens                                                                         | Where  |
| ----- | ------------------------------------------------------------------------------------ | ------ |
| **1** | Shipment history is copied from the source in **batches**, driven by a control table | Bronze |
| **2** | New shipments keep arriving, and an **incremental load** picks up only the new ones  | Bronze |
| **3** | Reference files (carriers, SLA, customers, routes, lanes, fuel prices) are loaded    | Bronze |
| **4** | Data is **cleaned, checked and combined**. Bad rows go to a quarantine table         | Silver |
| **5** | Data is reshaped into a **star schema** for Power BI                                 | Gold   |
 
---
 
## The business problem
 
| Problem                                                                                     | What it causes                                   |
| ------------------------------------------------------------------------------------------- | ------------------------------------------------ |
| Reports arrive **36–72 hours late**                                                         | Decisions are made on old data                   |
| Data is **scattered** across the ERP, CSV files and Excel                                   | Analysts spend most of their time joining tables |
| **No single truth**: East and West regions report different on-time % for the same carriers | Carrier SLA breaches get disputed                |
| The live shipment-tracking system **must not be disturbed**                                 | Analytics has to run separately from it          |
 
**Goal:** one governed source of freight data, refreshed daily and ready by **07:00 AM**, with zero data loss, full lineage, and no personal data in reports.
 
The finished model must answer these questions:
 
| Question                                | KPI                              |
| --------------------------------------- | -------------------------------- |
| Did we deliver when we promised?        | On-time %                        |
| How many days late or early?            | Average delay (days)             |
| Did the carrier break its SLA?          | SLA breaches and penalty $       |
| One status label for the report?        | On Time / Breached / In Transit  |
| How long did the trip really take?      | Average transit days             |
| Is the route slower than planned?       | Days vs route plan               |
| How much fuel do we bill, and in total? | Fuel surcharge and total revenue |
| Who pays best per kg?                   | Revenue per kg and priority band |
 
---
 
## Architecture

  The diagram at the top of this page shows the full flow: sources → Data Factory ingestion → Bronze → Silver → Gold, then the planned semantic model and Power BI report.
 
| Layer      | Schema        | In plain words                                                                           |
| ---------- | ------------- | ---------------------------------------------------------------------------------------- |
| **Bronze** | `Opex_Bronze` | An exact copy of the source. Nothing is fixed, and history is kept.                      |
| **Silver** | `Opex_Silver` | Clean and trusted: duplicates removed, rules applied, tables joined, bad rows set aside. |
| **Gold**   | `Opex_Gold`   | Built for reporting: a star schema with no personal data.                                |
 
---
 
## Tech stack
 
- **Microsoft Fabric**: Lakehouse (Delta tables), SQL analytics endpoint, Data Factory pipelines, Notebooks
- **Pipeline activities**: Lookup, ForEach, Copy, Notebook, Wait, Invoke Pipeline
- **Processing**: PySpark and Spark SQL
- **Storage format**: Delta Lake
- **Coming next**: Fabric semantic model (Direct Lake), DAX, Power BI
 
---
 
## Data sources
 
**How the source is set up.** To stand in for an ERP database such as Oracle or SQL Server, three CSV files were uploaded to the Lakehouse and turned into tables in its `dbo` schema. The pipelines read them through the Lakehouse **SQL analytics endpoint**, using a SQL Server connection named `SQL erp connection`. This way the pipelines behave exactly as they would against a real ERP.
 
| Source table         | Content                                                    | Shipments |
| -------------------- | ---------------------------------------------------------- | --------- |
| `dbo.shipments`      | Shipments for 2023 and 2024 (`SHP0000001` to `SHP0005000`) | 5,000     |
| `dbo.shipments_2025` | A complete year, loaded as "new data"                      | –         |
| `dbo.shipments_2026` | A year still in progress, loaded as "new data"             | –         |
 
**Reference files** (stored in the Lakehouse `Files` area):
 
| Source                                  | Format    | Loaded by                                        | Bronze table                    |
| --------------------------------------- | --------- | ------------------------------------------------ | ------------------------------- |
| Shipments                               | SQL table | `Batch Loading`, then `PL_Shipments_Incremental` | `shipments`                     |
| Carriers (2026 mapping)                 | CSV       | `Pipeline_for_dim_tables`                        | `carriers updated mapping 2026` |
| Carriers                                | CSV       | `Pipeline_for_dim_tables`                        | `carriers`                      |
| Carrier SLA                             | CSV       | `Pipeline_for_dim_tables`                        | `carrier_sla`                   |
| Customers                               | CSV       | `Pipeline_for_dim_tables`                        | `customers`                     |
| Routes                                  | CSV       | `Pipeline_for_dim_tables`                        | `routes`                        |
| Lane mapping                            | CSV       | `Pipeline_for_dim_tables`                        | `lane_mapping`                  |
| Fuel prices (several `fuel*.csv` files) | CSV       | `Pipeline_for_Fuel_Charges`                      | `fuel charges`                  |
 
---
 
## Part 1: Loading data into Bronze
 
### 1.1 Batch loading: the one-time load of history
 
**Idea:** a **batch (full) load** splits a large history into smaller chunks and loads them one after another. Think of a 100 MB table loaded as four 25 MB batches. It is run **once**.
 
Instead of hard-coding the chunks, the plan lives in a **control table**, and the pipeline simply reads it. To change the plan, edit rows, not the pipeline.
 
**The control table** `dbo.ShipmentsControlTable` (created by the `ShipmentsControlTable` notebook):
 
| Column             | Meaning                         |
| ------------------ | ------------------------------- |
| `TaskID`           | Batch number                    |
| `SourceTableName`  | Table to read from              |
| `FilterQuery`      | The SQL that selects this batch |
| `DestinationTable` | Bronze table to write to        |
| `CopyEnable`       | On/off flag for the batch       |
 
It holds **4 batches of 1,250 shipments**: `SHP0000001–SHP0001250`, `SHP0001251–SHP0002500`, `SHP0002501–SHP0003750` and `SHP0003751–SHP0005000`.
 
> In a real company you would usually split by a **date column** (last-updated or entry date) instead of an ID range. For example, 10 years of data (2015–2025) could be loaded as 5 batches of two years each.
 
**The pipeline `Batch Loading`:**
 
```
Lookup  ───────►  ForEach (one at a time)  ───────►  Copy data
read the          loop over the batches               run the batch's FilterQuery
control table                                         and append the rows to
                                                      Opex_Bronze.shipments
```

<img width="625" height="337" alt="image" src="https://github.com/user-attachments/assets/0c371342-94c6-4ce3-830b-1b2780df8a43" />

**Why it is built this way**
- A failed batch can be re-run on its own.
- The source system only receives small range queries, never one huge extract.
- After the load, compare the Bronze row count with the source: both should be 5,000.
 
### 1.2 Incremental loading: only the new shipments
 
**Idea:** after the first load, new shipments keep arriving. Instead of reloading everything, load **only the rows we do not have yet**.
 
In this project the source already holds 2023 and 2024. Two more tables, `shipments_2025` and `shipments_2026`, represent data that arrives later: 2025 is a complete year, and 2026 is still in progress.
 
Three objects work together:
 
```
PL_Master_IncrementalLoad                      (the "conductor": loops over the year tables)
   │
   └─ for each year table (shipments_2025, shipments_2026), one at a time:
        │
        ├─ 1. NB_Add_New_Shipments        new shipments appear in dbo.shipments
        ├─ 2. Wait 60 seconds             gives the SQL endpoint time to see the new rows
        └─ 3. PL_Shipments_Incremental    copy only the new rows into Bronze
```

<img width="636" height="195" alt="image" src="https://github.com/user-attachments/assets/249e6d13-6b44-4b98-a32f-0f12ac0dd328" />

<img width="607" height="315" alt="image" src="https://github.com/user-attachments/assets/42e7ac2f-3cb1-4df6-8a15-280e3fc8f205" />
 
**`NB_Add_New_Shipments`** simulates new data arriving in the source. It takes a parameter `year_table` and inserts that table's shipments into `dbo.shipments`, **skipping IDs that are already there**, so rows from the batch load are never picked up twice.
 
**`PL_Shipments_Incremental`** is where the incremental logic lives:
 
1. **Lookup_LastLoadedID** asks Bronze for its **watermark**, the highest shipment ID already loaded:
   `SELECT ISNULL(MAX(shipment_id), '') FROM Opex_Bronze.shipments`
2. **Copy data** reads only rows **newer than the watermark** and appends them to Bronze:
   `SELECT * FROM dbo.shipments WHERE shipment_id > '<last loaded ID>'`
 
**Why this is a good pattern**
- The watermark is read **from the target itself**, so no separate "last run" table can drift out of sync.
- Running it twice in a row loads nothing the second time.
- Shipment IDs are fixed-width (`SHP0000001`), so comparing them as text gives the right order.
 
### 1.3 Reference data: dimension files and fuel prices
 
| Pipeline                        | What it does                                                                                                                                                                  |
| ------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **`Pipeline_for_dim_tables`**   | Takes a list of file names (parameter `files`) and loops over it, running 3 copies in parallel. Each name `X` is read from `Files/X.csv` and written to the Bronze table `X`. |
| **`Pipeline_for_Fuel_Charges`** | Reads **every file matching `fuel*.csv`** and combines them into one Bronze table, `fuel charges`.                                                                            |
 
Both append into `Opex_Bronze`.

<img width="290" height="305" alt="image" src="https://github.com/user-attachments/assets/1e9f7802-3a31-42f6-87a1-386d08764f59" />

---
 
## Part 2: Silver layer (clean and enrich)
 
Notebook: [`NB_Bronze_to_Silver_to_Gold_Freight`](notebooks/NB_Bronze_to_Silver_to_Gold_Freight.ipynb), Part 1.
 
| Step                           | What happens                                                                                                                                                                                      |
| ------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Prepare reference tables**   | Keep the needed columns, clean stray characters, remove duplicate keys, rename clashing columns (`region` → `route_region`).                                                                      |
| **Remove duplicate shipments** | One row per `shipment_id`.                                                                                                                                                                        |
| **Validate**                   | Rules split shipments into *valid* and *quarantine* (see [Data quality](#data-quality-and-data-protection)).                                                                                      |
| **Calculate**                  | `IsOnTime`: for `Delivered` shipments only, was it delivered on or before the estimated date? Returned, lost, cancelled and in-transit shipments are left empty, so they do not affect on-time %. |
| **Enrich**                     | Left-join carriers + SLA, routes, lanes, customers and the month's fuel prices.                                                                                                                   |
| **Check the joins**            | No duplicate columns and row count unchanged. Any unmatched carrier, route, lane, customer or fuel month **stops the run**.                                                                       |
| **Apply fuel surcharge rule**  | The surcharge applies only to the transport modes listed in `applied_to_modes` (Road and Rail). Air shipments get 0.                                                                              |
| **Save**                       | `silver_freight_transactions` (one row per valid shipment) and `quarantine_shipments`.                                                                                                            |
 
Every Silver row records **when** it was processed, **from where**, and **by which run** (`IngestionDate`, `SourceFile`, `PipelineRunID`).
 
Because Silver is rebuilt from all of Bronze on each run, shipments added by the incremental load are picked up automatically.
 
---
 
## Part 3: Gold layer (star schema)
 
Notebook: same file, Part 2.
 
```
                       dim_carrier
                           │
   dim_customer ───── fact_shipments ───── dim_route
                           │
                       dim_date
```
 
| Table            | Type      | One row per                  |
| ---------------- | --------- | ---------------------------- |
| `fact_shipments` | Fact      | shipment                     |
| `dim_carrier`    | Dimension | carrier (with its SLA terms) |
| `dim_customer`   | Dimension | customer (masked)            |
| `dim_route`      | Dimension | route (merged with its lane) |
| `dim_date`       | Dimension | calendar day                 |
 
- **Carrier, customer and route dimensions come from the reference tables**, not from Silver. This keeps every master record and makes the integrity checks a real comparison with the fact table.
- **One shared date table** serves all three dates in the fact table. The fact table carries three date keys (`ShipDateKey`, `EstimatedDeliveryKey`, `ActualDeliveryKey`, written like `20240317`) that match `dim_date[DateKey]`.
- **Route and lane are merged**, because each route has exactly one lane.
- The notebook ends with **integrity checks** (every key in the fact table exists in its dimension) and a sample query: on-time % by carrier, with total revenue (all valid shipments) shown separately from the revenue behind the on-time figure.
 
---
 
## Data quality and data protection
 
### Validation rules
Rows that fail a rule go to `Opex_Silver.quarantine_shipments` **with the reason**. They are not silently deleted.
 
| Rule                                      | Reason code                |
| ----------------------------------------- | -------------------------- |
| Missing `shipment_id`                     | `NULL_SHIPMENT_ID`         |
| `weight_kg` missing or ≤ 0                | `INVALID_WEIGHT`           |
| `freight_revenue` missing                 | `NULL_REVENUE`             |
| Cancelled in the source (`is_void = 'Y'`) | `VOID_SHIPMENT`            |
| Delivered before it was shipped           | `DELIVERED_BEFORE_SHIPPED` |
 
The notebook checks that **valid rows + quarantined rows = de-duplicated rows**, so nothing disappears.
 
### Data protection
- `customer_id` is replaced by a SHA-256 `CustomerKey` in Silver, Gold **and the quarantine table**. Reports can still analyse per customer without seeing the real ID.
- The notebook supports a **secret salt** from Azure Key Vault: set `KEY_VAULT_URL` in Step 1. It is empty by default, and keys are then **unsalted**, so someone who knows the ID format could guess them.
- Bronze keeps the raw IDs, so access to it should be restricted.

---

## Results of the run
 
Numbers from the full notebook run on the real data:
 
**Silver: from raw shipments to trusted shipments**
 
| Stage                      | Rows      | Note                                                        |
| -------------------------- | --------- | ----------------------------------------------------------- |
| Raw shipments in Bronze    | 5,653     | 5,000 from batch loading, the rest from incremental loading |
| Duplicates removed         | 0         | every `shipment_id` was already unique                      |
| **Valid, saved to Silver** | **5,358** | 94.8% of the raw rows                                       |
| **Quarantined**            | **295**   | 5.2%, all voided shipments (`VOID_SHIPMENT`)                |
 
Valid + quarantine = 5,358 + 295 = 5,653, so **no row was lost**. The joins did not change the row count (5,358 before and after), and there are no duplicate column names. `silver_freight_transactions` has **48 columns** and one row per `shipment_id`.
 
**Gold: the star schema**
 
| Table            | Rows  | Columns |
| ---------------- | ----- | ------- |
| `fact_shipments` | 5,358 | 24      |
| `dim_carrier`    | 30    | 10      |
| `dim_customer`   | 200   | 6       |
| `dim_route`      | 50    | 14      |
| `dim_date`       | 1,375 | 10      |
 
**Checks that passed**
- The fuel table has exactly one row per month (0 months with duplicates), so the fuel join is safe.
- All 7 Gold integrity checks returned `OK`: the fact table has the same row count as Silver, and every carrier, customer, route and date key exists in its dimension.
 
---
 
## Lessons learned
 
**The ForEach must be sequential when writing to a Delta table.**
My first run of `Batch Loading` had the ForEach in its default (parallel) mode. Two of the four copies succeeded and two failed. Several copy activities were writing to the same Lakehouse Delta table at the same moment, and the concurrent writes conflicted. Ticking **Sequential** fixed it, so the batches now write one after another.
(`Pipeline_for_dim_tables` can run in parallel because each copy writes to a *different* table.)
 
---
 
## How to run the project
 
Run in this order, with `Opex_Logistics_Lakehouse` as the default Lakehouse:
 
| #   | Run                                   | Purpose                                               |
| --- | ------------------------------------- | ----------------------------------------------------- |
| 1   | `ShipmentsControlTable` notebook      | Create and fill the control table                     |
| 2   | `Batch Loading` pipeline              | Load the first 5,000 shipments into Bronze            |
| 3   | `Pipeline_for_dim_tables`             | Load carriers, SLA, customers, routes, lanes          |
| 4   | `Pipeline_for_Fuel_Charges`           | Load the fuel price files                             |
| 5   | `PL_Master_IncrementalLoad`           | Load new shipments (repeat whenever new data arrives) |
| 6   | `NB_Bronze_to_Silver_to_Gold_Freight` | Build Silver, quarantine and all Gold tables          |

**Optional, before step 6:** store a secret named `customer-salt` in Azure Key Vault and set `KEY_VAULT_URL` in Step 1 of the notebook. Keep the same salt between runs, or every `CustomerKey` changes.
 
> **Important:** every load **appends**. If you run a pipeline a second time, clear its Bronze table first, or you will load duplicates.
 
---
 
## What's next
 
The data engineering work is done. The remaining phases are:
 
**Semantic model** (Fabric, on the Gold tables)
- **Relationships:** the fact table joins to each dimension, one-to-many, on keys rather than names.
- **DAX measures:** on-time delivery %, revenue, fuel surcharge (average the rate over Road and Rail only, because Air is 0).
- **Date relationships:** one active and two inactive relationships to `dim_date`, switched with `USERELATIONSHIP`.
- **Direct Lake:** the model reads the Gold tables directly, with customer IDs already pseudonymised.
- **Row-level security:** for example, a regional manager sees only their region.
 
**Power BI report**
- **Carrier scorecard:** on-time % against the SLA target, SLA breaches and penalties.
- **Lane and revenue:** revenue by lane and region, and the impact of fuel surcharge.
- **Daily delivery:** data fresh by 7 AM, shared through a Fabric app.
 
**Roadmap**
- [x] Metadata-driven batch loading
- [x] Incremental loading with a watermark
- [x] Reference data and fuel price loading
- [x] Silver layer with data-quality rules and quarantine
- [x] Gold layer, star schema
- [ ] Schedule the master pipeline to run daily
- [ ] Enable the Key Vault salt and `VACUUM` old table versions that hold raw IDs
- [ ] Semantic model
- [ ] Power BI report
 
---