# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "bd6e979d-2972-4cc1-904f-d73a3a66ce4e",
# META       "default_lakehouse_name": "Opex_Logistics_Lakehouse",
# META       "default_lakehouse_workspace_id": "fd4403b6-2140-4fd6-9d6c-3951dc057add",
# META       "known_lakehouses": [
# META         {
# META           "id": "bd6e979d-2972-4cc1-904f-d73a3a66ce4e"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Opex Logistics — Unified Freight Intelligence Platform
# ## Medallion pipeline on Microsoft Fabric: Bronze → Silver → Gold
# 
# **What this notebook does.** It takes the raw freight files that the Data Factory pipeline loaded into the Lakehouse and turns them, step by step, into clean, trustworthy tables that a Power BI report can use.
# 
# **Business questions the finished model can answer**
# - Which carriers deliver on time, and which are breaching their SLA?
# - Which routes and lanes earn the most freight revenue?
# - How do fuel prices and fuel surcharges move with shipment volume and revenue?
# - Which shipments are bad data, and why were they rejected?
# 
# ---
# 
# ### The medallion architecture in one table
# 
# | Layer | Schema | What it holds | Who uses it |
# |---|---|---|---|
# | **Bronze** | `Opex_Bronze` | Raw copies of the source files. Nothing is fixed. | Data engineers |
# | **Silver** | `Opex_Silver` | Cleaned, validated and joined data: one wide table with one row per valid shipment, plus a quarantine table for rejected rows. | Data engineers, analysts |
# | **Gold** | `Opex_Gold` | A star schema (one fact table and four dimension tables) built for reporting. | Power BI and business users |
# 
# ### Notebook map
# 
# | Part | Step | Title |
# |---|---|---|
# | **1 · Silver** | 1 | Setup and configuration |
# | | 2 | Load and inspect the raw shipments |
# | | 3 | Prepare the reference tables (carriers, SLA, customers, fuel, routes, lanes) |
# | | 4 | Data-quality rules and quarantine |
# | | 5 | Business calculation: delivered on time? |
# | | 6 | Enrich shipments with the reference tables (joins) |
# | | 7 | Choose the final Silver columns |
# | | 8 | Write the Silver and quarantine tables |
# | | 9 | Validate Silver |
# | **2 · Gold** | 10 | Star schema design |
# | | 11 | Build the dimension tables |
# | | 12 | Build the fact table |
# | | 13 | Validate Gold and run a sample business query |
# | | 14 | Known limitations and next steps |
# 
# ### How to run it
# 1. Open the notebook with **Opex_Logistics_Lakehouse** attached as the default Lakehouse (already set in this file).
# 2. Make sure the Data Factory pipeline `Pipeline_for_dim_tables` has loaded the Bronze tables.
# 3. Choose **Run all**. Every cell can be re-run safely, because each write *overwrites* its target table.


# MARKDOWN ********************

# ### The Bronze source tables
# 
# | Bronze table | What it contains | Key column |
# |---|---|---|
# | `shipments` | One row per shipment: dates, status, weight, rate, revenue, ports | `shipment_id` |
# | `carriers updated mapping 2026` | Carrier master: name, tier, transport mode, region, who acquired them | `carrier_id` |
# | `carrier_sla` | Service-level agreement per carrier: on-time target, maximum delay, penalty | `carrier_id` |
# | `customers` | Customer master: sector, account tier, credit limit, location | `customer_id` |
# | `fuel charges` | Monthly fuel surcharge percentage and diesel price | `period_month` |
# | `routes` | Origin → destination routes with distance and transit days | `route_id` |
# | `lane_mapping` | Freight lane details for each route: code, name, tier, average rate | `route_id` |

# MARKDOWN ********************

# ---
# # Part 1 · Silver layer — clean, validate, enrich
# 
# **Goal:** turn raw shipments into one trustworthy table, `Opex_Silver.silver_freight_transactions`, with one row per valid shipment.
# 
# Silver does four jobs:
# 1. **Clean:** remove duplicates and stray characters.
# 2. **Protect:** hide customer identifiers (see Step 3.4).
# 3. **Validate:** send bad records to a quarantine table instead of silently dropping them.
# 4. **Enrich:** join in carrier, SLA, route, lane, customer and fuel details.

# MARKDOWN ********************

# ## Step 1 · Setup and configuration
# 
# We import the PySpark helpers and define the schema names in one place, so a rename only needs to be changed here.
# 
# `PIPELINE_RUN` is a unique ID generated every time the notebook runs. It is stamped on every Silver and Gold row, so you can always tell **which run produced which data**. This is called *lineage*.

# CELL ********************

from pyspark.sql import functions as f   # f.col(), f.when(), f.sum() ...
import uuid                              # used to generate a unique ID per pipeline run

# ── Schema (layer) names ─────────────────────────────────────────────────────
BRONZE = "Opex_Bronze"   # raw data
SILVER = "Opex_Silver"   # cleaned and enriched data
GOLD   = "Opex_Gold"     # star schema for reporting

# ── Secret salt for customer keys (see Step 3.4) ────────────────────────────
KEY_VAULT_URL = ""               # e.g. "https://<your-vault>.vault.azure.net/"
SALT_SECRET   = "customer-salt"  # name of the secret inside that vault

# ── Run identifier (lineage) ─────────────────────────────────────────────────
PIPELINE_RUN = str(uuid.uuid4())

# Silver is a schema inside this Lakehouse. Create it if it does not exist yet.
# (saveAsTable creates tables but never creates a missing schema.)
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER}")

print("Bronze schema :", BRONZE)
print("Silver schema :", SILVER)
print("Gold schema   :", GOLD)
print("Pipeline run  :", PIPELINE_RUN)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 2 · Load and inspect the raw shipments
# 
# Always look at raw data before changing it. We check three things:
# - the **schema** (column names and data types),
# - the **row count**, which we reuse later to prove that no rows were lost,
# - a **sample** of the rows.
# 
# Notice that `shipment_date` is a *timestamp* (date and time), while `estimated_delivery` and `actual_delivery` are plain *dates*. That matters in Step 4.

# CELL ********************

# Read the raw shipments exactly as the Data Factory pipeline landed them
df_ship_raw = spark.table(f"{BRONZE}.shipments")

raw_rows = df_ship_raw.count()
print("Raw shipment rows:", raw_rows)

df_ship_raw.printSchema()     # note the () — without them Python prints the method, not the schema
display(df_ship_raw.drop("customer_id"))     # keep raw IDs out of saved outputs

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Which tables exist in Bronze? Handy to confirm the pipeline loaded all of them.
display(spark.sql(f"SHOW TABLES IN {BRONZE}"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 3 · Prepare the reference tables
# 
# Before we can join anything onto the shipments, each reference table must be **clean and unique on its key**. If a key such as `carrier_id` appeared twice, every shipment of that carrier would be duplicated by the join and revenue would be overstated.
# 
# The recipe for every table below is the same:
# 1. Select only the columns we need.
# 2. Fix anything dirty.
# 3. `dropDuplicates` on the key, so each key appears exactly once.

# MARKDOWN ********************

# ### 3.1 Carriers
# The carrier master tells us each carrier's **tier**, **transport mode** (Road, Rail, Air …) and **primary region**.
# 
# `acquired_by` contains stray non-printable characters from the CSV export. We replace anything outside printable ASCII (characters `space` to `~`) with a space and trim the ends. We also rename it to `AcquiredBy` to match the other Silver column names.

# CELL ********************

df_car_raw = spark.table(f"{BRONZE}.`carriers updated mapping 2026`")   # backticks: the table name has spaces

df_car = (df_car_raw
    .select(
        "carrier_id", "carrier_name", "carrier_tier", "transport_mode", "primary_region",
        # clean the text: non-printable characters -> space, then trim
        f.trim(f.regexp_replace(f.col("acquired_by"), r"[^\x20-\x7E]", " ")).alias("AcquiredBy"),
    )
    .dropDuplicates(["carrier_id"]))        # one row per carrier

display(df_car)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 3.2 Carrier SLA (service-level agreement)
# The SLA table defines what each carrier **promised**: the minimum on-time percentage, the maximum acceptable delay in days, and the penalty per breach.
# 
# We keep only the SLA columns. `carrier_name` and `carrier_tier` already come from the carrier table, and keeping them here would create duplicate column names after the join.

# CELL ********************

df_sla = (spark.table(f"{BRONZE}.carrier_sla")
    .select("carrier_id", "on_time_threshold_pct", "max_delay_days",
            "damage_rate_threshold", "penalty_per_breach_usd", "review_frequency")
    .dropDuplicates(["carrier_id"]))

display(df_sla)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 3.3 Carrier + SLA combined
# Carriers and SLA share the key `carrier_id`, so we join them once here. The shipments then need only a single join to get all carrier information.
# 
# We use a **left join** so that a carrier without an SLA row is kept (with empty SLA columns) rather than lost.

# CELL ********************

df_car_full = df_car.join(df_sla, on="carrier_id", how="left")

# Sanity check: the columns that Silver and Gold rely on must be present
needed = ["transport_mode", "primary_region", "AcquiredBy", "on_time_threshold_pct"]
print("Missing carrier columns:", [c for c in needed if c not in df_car_full.columns] or "none")
print("Carrier rows:", df_car_full.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 3.4 Customers: protect personal data
# **Rule:** the main analytics table must not expose customer identifiers.
# 
# We handle this by **pseudonymisation**: `customer_id` is turned into `CustomerKey` with SHA-256. Analysts can still count, group and join per customer, but the real ID is not visible in Silver or Gold. The raw `customer_id` is kept *only inside this notebook* to join onto shipments in Step 6, and is dropped from the final table in Step 7.
# 
# The other option would be to drop the identifier completely. We keep a key because the business needs to analyse *per customer*.
# 
# The ID is combined with a **secret salt** from Azure Key Vault before hashing, because IDs such as `CUST0001` are easy to guess. Set `KEY_VAULT_URL` in Step 1 to switch this on. Changing the salt changes every `CustomerKey`, so rebuild Silver and Gold together.

# CELL ********************

df_cust_raw = spark.table(f"{BRONZE}.customers")

# The salt is read at run time, so it is never stored in the notebook or in Git
if KEY_VAULT_URL:
    salt = notebookutils.credentials.getSecret(KEY_VAULT_URL, SALT_SECRET)
else:
    salt = ""
    print("WARNING: KEY_VAULT_URL is empty, so customer keys are UNSALTED and can be guessed.")


def customer_key():
    # SHA-256 of secret salt + customer_id (a missing ID stays NULL)
    return f.sha2(f.concat(f.lit(salt), f.col("customer_id").cast("string")), 256)


df_cust = (df_cust_raw
    .select(
        customer_key().alias("CustomerKey"),            # masked key for reporting
        "customer_id",                                  # kept temporarily for the join, dropped in Step 7
        "sector",
        "account_tier",
        "credit_limit",
        f.col("city").alias("customer_city"),           # renamed so it cannot be confused with route cities
        f.col("state").alias("customer_state"),
    )
    .dropDuplicates(["customer_id"]))

display(df_cust.drop("customer_id"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 3.5 Fuel charges
# Fuel surcharge and diesel price are published **once per month**. Each shipment will pick up the values for the month it shipped in.
# 
# **Check first:** the join is only safe if there is exactly one fuel row per month. Two rows for the same month would duplicate every shipment of that month.
# 
# We convert `period_month` (a timestamp such as `2024-03-01 00:00:00`) to a plain date called `fuel_month`. Matching on a date is more reliable than matching on text such as `"2024-03"`.

# CELL ********************

df_fuel_raw = spark.table(f"{BRONZE}.`fuel charges`")

# Check: how many months appear more than once? Must be 0 for a safe join.
dup_months = df_fuel_raw.groupBy("period_month").count().filter("count > 1").count()
print("Months with more than one fuel row:", dup_months, "(must be 0)")

df_fuel = (df_fuel_raw
    .select(
        f.to_date("period_month").alias("fuel_month"),   # first day of the month, as a date
        "fuel_surcharge_pct",
        "diesel_price_usd",                              # spelling matches the source column
        "applied_to_modes",                              # which transport modes pay the surcharge
    )
    .dropDuplicates(["fuel_month"]))

display(df_fuel)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 3.6 Routes
# A **route** is an origin → destination pair with its distance and expected transit time.
# 
# Routes and lanes (next step) both have a `region` column. We rename the route one to `route_region` so both can live in the same table without a name clash.

# CELL ********************

df_route = (spark.table(f"{BRONZE}.routes")
    .select("route_id", "origin_city", "destination_city",
            "distance_miles", "estimated_transit_days", "lane_type",
            f.col("region").alias("route_region"))       # renamed: lanes have their own `region`
    .dropDuplicates(["route_id"]))

display(df_route)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 3.7 Lanes
# A **lane** adds commercial details to a route: its code, name, tier (e.g. *Spot* or *Secondary*), sub-region and average freight rate. There is one lane per route, so we join on `route_id`.

# CELL ********************

df_lane = (spark.table(f"{BRONZE}.lane_mapping")
    .select("route_id", "lane_id", "lane_code", "lane_name",
            "region", "sub_region", "lane_tier", "avg_freight_rate")
    .dropDuplicates(["route_id"]))                       # one lane per route

display(df_lane)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 4 · Data-quality rules and quarantine
# 
# ### Why quarantine?
# Bad records must never reach reports, but they must not vanish silently either. So we **split** the shipments in two:
# - **Valid** records continue to Silver.
# - **Rejected** records go to a **quarantine table**, each with the *reason* it failed, so the source team can fix them.
# 
# ### 4.1 Remove duplicate shipments
# `shipment_id` must be unique. We keep one row per ID.
# 
# Rows with a **missing** `shipment_id` are set aside first and added back afterwards. Otherwise `dropDuplicates` would treat all the NULLs as "the same ID" and collapse them into one row, which would hide how many bad rows there really are.
# 
# > `dropDuplicates` keeps an arbitrary copy of each duplicated ID. That is fine when duplicates are exact copies. If they can differ (for example, a corrected record arrives later), keep the newest one with a window function instead.

# CELL ********************

has_id = f.col("shipment_id").isNotNull()

df_ship = (df_ship_raw.filter(has_id).dropDuplicates(["shipment_id"])     # one row per real ID
           .unionByName(df_ship_raw.filter(~has_id)))                     # keep every NULL-ID row (rejected below)

dedup_rows = df_ship.count()
print(f"Raw rows            : {raw_rows}")
print(f"After de-duplication: {dedup_rows}  ({raw_rows - dedup_rows} duplicate rows removed)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 4.2 The validation rules
# 
# | Rule | Rejection reason | Why it is a problem |
# |---|---|---|
# | `shipment_id` is empty | `NULL_SHIPMENT_ID` | We cannot identify the shipment. |
# | `weight_kg` is empty or ≤ 0 | `INVALID_WEIGHT` | A shipment cannot weigh nothing, and freight is priced by weight. |
# | `freight_revenue` is empty | `NULL_REVENUE` | It would distort revenue totals. |
# | `is_void` = `Y` | `VOID_SHIPMENT` | The shipment was cancelled in the source system. |
# | delivered **before** it shipped | `DELIVERED_BEFORE_SHIPPED` | The dates are impossible. |
# 
# The rules sit in a `when(...).when(...)` chain. Spark checks them **in order and stops at the first one that matches**, so each rejected row carries **one** reason (the first rule it breaks). Rows that pass every rule get `NULL`, which means *valid*.

# CELL ********************

reason = (
    f.when(f.col("shipment_id").isNull(), "NULL_SHIPMENT_ID")
     .when(f.col("weight_kg").isNull() | (f.col("weight_kg") <= 0), "INVALID_WEIGHT")   # () needed around <= when using |
     .when(f.col("freight_revenue").isNull(), "NULL_REVENUE")
     .when(f.col("is_void") == "Y", "VOID_SHIPMENT")
     .when(f.col("actual_delivery") < f.to_date("shipment_date"), "DELIVERED_BEFORE_SHIPPED")
     # no .otherwise(): a row that breaks no rule is left as NULL = valid
)

# cache() avoids recomputing the de-duplication for every count below
df_checked = df_ship.withColumn("RejectionReason", reason).cache()

# Summary: how many rows passed or failed each rule?
display(df_checked
        .groupBy(f.coalesce("RejectionReason", f.lit("VALID")).alias("Result"))
        .count()
        .orderBy(f.desc("count")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 4.3 Split into valid and quarantine
# The quarantine rows keep **their original columns** (with `customer_id` replaced by `CustomerKey`) so someone can investigate them, plus the rejection reason, the time of rejection and the pipeline run ID.

# CELL ********************

# Valid shipments continue to Silver
df_valid = (df_checked
    .filter(f.col("RejectionReason").isNull())
    .drop("RejectionReason"))

# Rejected shipments go to quarantine, with the reason and lineage columns
df_quarantine = (df_checked
    .filter(f.col("RejectionReason").isNotNull())
    .withColumn("CustomerKey", customer_key())           # keep a key for investigation ...
    .drop("customer_id")                                 # ... but not the raw ID
    .withColumn("QuarantinedAt", f.current_timestamp())
    .withColumn("PipelineRunID", f.lit(PIPELINE_RUN)))

valid_rows = df_valid.count()
quarantine_rows = df_quarantine.count()
print(f"Valid      : {valid_rows}")
print(f"Quarantine : {quarantine_rows}")

# Reconciliation: every row must land in exactly one of the two groups
assert valid_rows + quarantine_rows == dedup_rows, "Rows were lost or duplicated during the split!"
print("Reconciliation OK: valid + quarantine = de-duplicated rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 5 · Business calculation: was the shipment delivered on time?
# 
# ### The three delivery dates
# | Date | Meaning | Example |
# |---|---|---|
# | Order date | The customer placed the order | 15-10-2026 |
# | `shipment_date` | The goods left the warehouse | 16-10-2026 |
# | `estimated_delivery` | The promised delivery date (automated, usually 3–5 days after shipping) | 20-10-2026 |
# | `actual_delivery` | The day the customer actually received the goods | 21-10-2026 |
# 
# ### The rule
# **On time = a `Delivered` shipment whose `actual_delivery` is on or before `estimated_delivery`.**
# In the example above the shipment arrived one day late, so `IsOnTime = false`.
# 
# | Shipment | `IsOnTime` |
# |---|---|
# | status is not `Delivered` (Returned, In Transit, Lost, Cancelled ...) | `NULL`: not part of this KPI |
# | `Delivered` with a missing date | `NULL`: we cannot judge |
# | `Delivered` on or before the estimate | `true` |
# | `Delivered` after the estimate | `false` |
# 
# `NULL` rows do not count for or against a carrier's on-time percentage.


# CELL ********************

df_valid = df_valid.withColumn(
    "IsOnTime",
    # only successful deliveries are judged; Returned, Lost, Cancelled, In Transit etc. stay NULL
    f.when(f.col("shipment_status") == "Delivered",
           f.col("actual_delivery") <= f.col("estimated_delivery")))

# Quick look: status and dates next to the result
df_valid.select("shipment_status", "estimated_delivery", "actual_delivery", "IsOnTime").show(10)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 6 · Enrich the shipments with the reference tables
# 
# Now everything comes together. Each join adds one family of columns to every valid shipment:
# 
# | Join | Matched on | Adds |
# |---|---|---|
# | carriers + SLA | `carrier_id` | carrier name, tier, transport mode, region, SLA terms |
# | routes | `route_id` | origin and destination city, distance, transit days |
# | lanes | `route_id` | lane code, name, tier, average rate |
# | customers | `customer_id` | masked `CustomerKey`, sector, account tier, credit limit, location |
# | fuel | `fuel_month` | fuel surcharge % and diesel price for the month of shipment |
# 
# All joins are **left joins**: a shipment is never dropped just because a reference row is missing. The reference tables are unique on their key (Step 3), so the number of rows must not change, and we check that afterwards.
# 
# For the fuel join we first compute the month each shipment belongs to: `trunc(shipment_date, "month")` turns `2024-03-17` into `2024-03-01`.

# CELL ********************

df_valid = df_valid.withColumn("fuel_month", f.trunc(f.to_date("shipment_date"), "month"))

df_silver = (df_valid
    .join(df_car_full, on="carrier_id",  how="left")
    .join(df_route,    on="route_id",    how="left")
    .join(df_lane,     on="route_id",    how="left")
    .join(df_cust,     on="customer_id", how="left")
    .join(df_fuel,     on="fuel_month",  how="left"))

display(df_silver)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 6.1 Check the joins
# Three things can go wrong with joins, so we test for all of them:
# 1. **Duplicate column names**, which would make later `select` calls ambiguous.
# 2. **Row count changed**, which means a reference table was not unique on its key (rows were multiplied).
# 3. **Unmatched keys**, i.e. shipments pointing at a carrier, route, lane, customer or fuel month that does not exist. These show up as NULLs.

# CELL ********************

from collections import Counter

# 1) No column name may appear twice
dups = [c for c, n in Counter(df_silver.columns).items() if n > 1]
print("Duplicate column names:", dups if dups else "none")

# 2) The joins must not add or remove rows
silver_rows = df_silver.count()
print(f"Rows before joins: {valid_rows} | after joins: {silver_rows}")
assert silver_rows == valid_rows, "Join changed the row count: a reference table has duplicate keys!"

# 3) Unmatched keys: stop the run if any shipment failed to find its reference row
check_cols = ["carrier_name", "origin_city", "lane_id", "CustomerKey", "fuel_surcharge_pct"]
missing = df_silver.select(
    [f.sum(f.col(c).isNull().cast("int")).alias(c) for c in check_cols]
).first().asDict()
print("Unmatched rows per check:", missing)
assert not any(missing.values()), f"Unmatched reference keys: {missing}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 6.2 Apply the fuel surcharge only to covered modes
# 
# `applied_to_modes` lists the transport modes that pay the surcharge. Shipments of other modes get a surcharge of 0. **Check the printed values against the business rule** before relying on this.

# CELL ********************

# Show the values first, so the matching rule can be confirmed against the data
df_silver.select("applied_to_modes").distinct().show(truncate=False)
df_silver.select("transport_mode").distinct().show()

modes = f.lower(f.col("applied_to_modes"))
applies = (f.col("applied_to_modes").isNull()                      # no restriction recorded
           | modes.rlike(r"\ball\b")                                # applies to all modes
           | f.expr("instr(lower(applied_to_modes), lower(transport_mode)) > 0"))

# Stop if nothing matches at all: that means the text format is not what this rule expects
assert df_silver.filter(f.col("applied_to_modes").isNotNull() & applies).limit(1).count() == 1 \
    or df_silver.filter(f.col("applied_to_modes").isNotNull()).limit(1).count() == 0, \
    "No shipment matches applied_to_modes: check the values printed above"

df_silver = df_silver.withColumn(
    "fuel_surcharge_pct",
    f.when(applies, f.col("fuel_surcharge_pct")).otherwise(f.lit(0.0)))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 7 · Choose the final Silver columns
# 
# We now pick **exactly** the columns Silver should contain, grouped by topic so the list is easy to read.
# 
# What is deliberately left out:
# - the raw `customer_id`, which is replaced by `CustomerKey` (data protection),
# - helper columns used only for joins (`fuel_month`) and source-system bookkeeping (`is_void`, `source_system`, `ingestion_timestamp`).
# 
# We also add **lineage columns** that record when the row was processed, from which table, and by which run.

# CELL ********************

df_silver_final = df_silver.select(
    # ── shipment + customer (no personal identifiers) ──
    "shipment_id", "CustomerKey", "shipment_status", "freight_type",
    "origin_port_code", "destination_port_code", "quantity",
    "sector", "account_tier", "credit_limit", "customer_city", "customer_state",

    # ── carrier + SLA ──
    "carrier_id", "carrier_name", "carrier_tier", "transport_mode",
    "primary_region", "AcquiredBy", "on_time_threshold_pct", "max_delay_days",
    "penalty_per_breach_usd", "review_frequency",

    # ── route + lane ──
    "route_id", "origin_city", "destination_city", "distance_miles",
    "estimated_transit_days", "lane_type", "route_region",
    "lane_id", "lane_code", "lane_name", "region", "sub_region",
    "lane_tier", "avg_freight_rate",

    # ── dates (time part removed so all three are plain dates) + delivery result ──
    f.to_date("shipment_date").alias("shipment_date"),
    f.to_date("estimated_delivery").alias("estimated_delivery"),
    f.to_date("actual_delivery").alias("actual_delivery"),
    "IsOnTime",

    # ── measures: weight, rates, revenue, fuel ──
    "weight_kg", "freight_rate", "freight_revenue",
    "fuel_surcharge_pct", "diesel_price_usd",

    # ── lineage: when, from where, and by which run ──
    f.current_timestamp().alias("IngestionDate"),
    f.lit(f"{BRONZE}.shipments").alias("SourceFile"),
    f.lit(PIPELINE_RUN).alias("PipelineRunID"),
)

print("Silver columns:", len(df_silver_final.columns))
display(df_silver_final)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 8 · Write the Silver and quarantine tables
# 
# Both tables are saved as **Delta** tables (the Lakehouse table format).
# - `mode("overwrite")` replaces the table on every run, so re-running never creates duplicates.
# - `overwriteSchema` lets the table pick up column changes (for example, a newly added column).

# CELL ********************

# ── Silver: one row per valid shipment ──
(df_silver_final.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{SILVER}.silver_freight_transactions"))

# ── Quarantine: rejected shipments with the reason ──
# Raw customer IDs are removed (Step 4.3). Still restrict access: these are rejected, unverified rows.
(df_quarantine.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{SILVER}.quarantine_shipments"))

print(f"Written: {SILVER}.silver_freight_transactions")
print(f"Written: {SILVER}.quarantine_shipments")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 9 · Validate Silver
# 
# We read the saved tables **back from the Lakehouse** (not from memory) to prove that what was stored is what we intended.

# CELL ********************

silver_check = spark.table(f"{SILVER}.silver_freight_transactions")
quarantine_check = spark.table(f"{SILVER}.quarantine_shipments")

n_silver = silver_check.count()
n_distinct = silver_check.select("shipment_id").distinct().count()

print(f"Silver rows           : {n_silver}")
print(f"Distinct shipment_ids : {n_distinct}")
print(f"Quarantine rows       : {quarantine_check.count()}")

assert n_silver == valid_rows,  "Silver row count does not match the valid shipments"
assert n_silver == n_distinct,  "Silver contains duplicate shipment_ids"
print("Silver validation passed")

# Why were rows rejected? (useful to share with the source-system owners)
display(quarantine_check.groupBy("RejectionReason").count().orderBy(f.desc("count")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ---
# # Part 2 · Gold layer — star schema for reporting
# 
# **Goal:** reshape the wide Silver table (about 50 columns) into a **star schema**, which is fast, easy to understand and exactly what Power BI is designed for.

# MARKDOWN ********************

# ## Step 10 · Star schema design
# 
# A star schema has one central **fact table** (the events and numbers) surrounded by **dimension tables** (the descriptions). Instead of repeating a carrier's name, tier and SLA on every one of its shipments, we store them once in `dim_carrier` and point to them with `carrier_id`.
# 
# ```
#                           dim_carrier
#                       (carrier_id, name, tier,
#                        SLA terms ...)
#                               │
#    dim_customer ──────── fact_shipments ──────── dim_route
#  (CustomerKey, sector,     (one row per           (route_id, cities, distance,
#   tier, credit limit)       shipment: keys,        lane code, lane tier ...)
#                             dates, weight,
#                             revenue, fuel ...)
#                               │
#                           dim_date
#                      (Date, Year, Quarter,
#                       Month, Day ...)
# ```
# 
# | Table | Type | One row per | Key |
# |---|---|---|---|
# | `fact_shipments` | Fact | shipment | `shipment_id` |
# | `dim_carrier` | Dimension | carrier | `carrier_id` |
# | `dim_customer` | Dimension | customer | `CustomerKey` |
# | `dim_route` | Dimension | route (with its lane) | `route_id` |
# | `dim_date` | Dimension | calendar day | `Date` / `DateKey` |
# 
# **One shared date table.** The fact table has three dates (shipment, estimated delivery, actual delivery). Instead of building three calendars, we build **one** `dim_date` and connect all three date keys (`ShipDateKey`, `EstimatedDeliveryKey`, `ActualDeliveryKey`) to its `DateKey`. This is called a *role-playing dimension*. In Power BI you create three relationships (one active, two inactive) and pick the one you need with `USERELATIONSHIP`.


# CELL ********************

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD}")

# Read Silver once. Every Gold table is derived from it.
df_silver = spark.table(f"{SILVER}.silver_freight_transactions")
print("Silver rows available for Gold:", df_silver.count())


def save_gold(df, table_name):
    # Save a DataFrame as a Gold Delta table (overwrite on every run) and report its size.
    (df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{GOLD}.{table_name}"))
    print(f"{GOLD}.{table_name}: {df.count()} rows, {len(df.columns)} columns")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 11 · Build the dimension tables
# 
# Carrier, customer and route dimensions are built from the **reference tables** prepared in Step 3, one row per key. Building them independently of the fact table makes the orphan checks in Step 13 meaningful. Run the whole notebook, because these cells reuse the Step 3 DataFrames.

# MARKDOWN ********************

# ### 11.1 `dim_carrier`
# Who carries the freight, and under which SLA.

# CELL ********************

dim_carrier = (df_car_full
    .select("carrier_id", "carrier_name", "carrier_tier", "transport_mode",
            "primary_region", "AcquiredBy", "on_time_threshold_pct", "max_delay_days",
            "penalty_per_breach_usd", "review_frequency"))

save_gold(dim_carrier, "dim_carrier")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 11.2 `dim_customer`
# Who ships with us: **masked key only**, no raw customer ID.
# 
# This table holds customer attributes only. Shipment-level columns (status, freight type, ports, quantity) belong to the fact table, because they change from shipment to shipment. Keeping them here would store an arbitrary one of a customer's many shipments.

# CELL ********************

dim_customer = (df_cust
    .select("CustomerKey", "sector", "account_tier", "credit_limit",
            "customer_city", "customer_state"))

save_gold(dim_customer, "dim_customer")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 11.3 `dim_route`
# Where freight travels: route details combined with their lane.

# CELL ********************

dim_route = (df_route
    .join(df_lane, on="route_id", how="left")
    .select("route_id", "origin_city", "destination_city", "distance_miles",
            "estimated_transit_days", "lane_type", "route_region",
            "lane_id", "lane_code", "lane_name", "region", "sub_region",
            "lane_tier", "avg_freight_rate"))

save_gold(dim_route, "dim_route")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 11.4 `dim_date`
# A calendar table with **one row for every day** from the first shipment to the last date that appears in the data. It lets reports group by year, quarter, month or weekday without repeating those columns on every fact row.
# 
# The end of the range is the latest of *shipment*, *estimated delivery* and *actual delivery*, so that no date in the fact table can fall outside the calendar.
# 
# `DateKey` is the date as a number (`20240317`), which is compact and sorts correctly. `Month` and `DayOfWeek` are numbers so that Power BI can sort month and day names in calendar order instead of alphabetically.

# CELL ********************

# 1) First and last date that appear anywhere in the shipment data
bounds = df_silver.agg(
    f.min("shipment_date").alias("start_date"),
    f.greatest(f.max("shipment_date"),
               f.max("estimated_delivery"),
               f.max("actual_delivery")).alias("end_date"))

# 2) One row for every day between them, then derive the calendar attributes
dim_date = (bounds
    .select(f.explode(f.sequence("start_date", "end_date")).alias("Date"))
    .select(
        f.date_format("Date", "yyyyMMdd").cast("int").alias("DateKey"),   # 20240317
        "Date",
        f.year("Date").alias("Year"),
        f.quarter("Date").alias("Quarter"),
        f.month("Date").alias("Month"),                                   # 3
        f.date_format("Date", "MMMM").alias("MonthName"),                 # March
        f.date_format("Date", "yyyy-MM").alias("YearMonth"),              # 2024-03
        f.dayofmonth("Date").alias("Day"),
        f.dayofweek("Date").alias("DayOfWeek"),                           # 1 = Sunday ... 7 = Saturday
        f.date_format("Date", "EEEE").alias("DayName")))                  # Sunday

save_gold(dim_date, "dim_date")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 12 · Build the fact table
# 
# `fact_shipments` has **one row per shipment**. It contains:
# - **keys** that point to the dimensions (`carrier_id`, `CustomerKey`, `route_id`, and the three date keys `ShipDateKey`, `EstimatedDeliveryKey`, `ActualDeliveryKey`),
# - **descriptive attributes** of the shipment itself (status, freight type, ports),
# - **measures**, the numbers we add up and average (weight, rate, revenue, fuel surcharge, diesel price, `IsOnTime`),
# - **lineage** columns.
# 
# A date key is the date written as a number (`2024-03-17` → `20240317`), which matches `dim_date[DateKey]`. `ActualDeliveryKey` is empty for shipments that are not delivered yet. The three plain dates stay in the table too, because they are handy for calculations such as days late.

# CELL ********************

def date_key(col_name):
    # Turn a date into a number: 2024-03-17 -> 20240317 (an empty date stays empty)
    return f.date_format(f.to_date(col_name), "yyyyMMdd").cast("int")


fact_shipments = df_silver.select(
    # ── keys -> dimensions ──
    "shipment_id", "carrier_id", "CustomerKey", "route_id",

    # ── shipment attributes ──
    "shipment_status", "freight_type", "origin_port_code", "destination_port_code",

    # ── date keys -> dim_date[DateKey]  (use these for the Power BI relationships) ──
    date_key("shipment_date").alias("ShipDateKey"),
    date_key("estimated_delivery").alias("EstimatedDeliveryKey"),
    date_key("actual_delivery").alias("ActualDeliveryKey"),

    # ── the dates themselves (handy for calculations such as days late) ──
    f.to_date("shipment_date").alias("shipment_date"),
    f.to_date("estimated_delivery").alias("estimated_delivery"),
    f.to_date("actual_delivery").alias("actual_delivery"),

    # ── measures ──
    "IsOnTime", "quantity", "weight_kg", "freight_rate", "freight_revenue",
    "fuel_surcharge_pct", "diesel_price_usd",

    # ── lineage ──
    "IngestionDate", "SourceFile", "PipelineRunID",
)

save_gold(fact_shipments, "fact_shipments")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 13 · Validate Gold and run a sample business query
# 
# ### 13.1 Referential integrity
# In a star schema every key in the fact table must exist in its dimension. A key with no match (an *orphan*) would silently disappear from any report that slices by that dimension. All numbers below should be **0**.

# CELL ********************

fact = spark.table(f"{GOLD}.fact_shipments")


def count_orphans(fact_df, fact_col, dim_name, dim_col):
    # Number of fact rows whose key is missing from the dimension (NULL keys count as orphans)
    dim_df = spark.table(f"{GOLD}.{dim_name}")
    return fact_df.join(dim_df, fact_df[fact_col] == dim_df[dim_col], "left_anti").count()


checks = {
    "fact rows differ from Silver rows":        fact.count() - df_silver.count(),
    "carrier_id not in dim_carrier":            count_orphans(fact, "carrier_id", "dim_carrier", "carrier_id"),
    "CustomerKey not in dim_customer":          count_orphans(fact, "CustomerKey", "dim_customer", "CustomerKey"),
    "route_id not in dim_route":                count_orphans(fact, "route_id", "dim_route", "route_id"),
    "ShipDateKey not in dim_date":              count_orphans(fact, "ShipDateKey", "dim_date", "DateKey"),
    # undelivered shipments legitimately have no actual delivery date, so only test the filled ones
    "EstimatedDeliveryKey not in dim_date":     count_orphans(fact.filter("EstimatedDeliveryKey IS NOT NULL"), "EstimatedDeliveryKey", "dim_date", "DateKey"),
    "ActualDeliveryKey not in dim_date":        count_orphans(fact.filter("ActualDeliveryKey IS NOT NULL"), "ActualDeliveryKey", "dim_date", "DateKey"),
}

for name, value in checks.items():
    print(f"{'OK  ' if value == 0 else 'FAIL'}  {name}: {value}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 13.2 Sample business query
# The proof that the model works: **on-time performance and revenue by carrier**, using one join from the fact table to one dimension. On-time % uses `Delivered` shipments only; `total_revenue` covers **all** valid shipments, and `evaluated_revenue` only those behind the on-time figure.

# CELL ********************

display(spark.sql(f'''
    SELECT  c.carrier_name,
            c.transport_mode,
            c.on_time_threshold_pct                                    AS sla_target_pct,
            COUNT(s.IsOnTime)                                          AS evaluated_shipments,
            ROUND(100 * AVG(CAST(s.IsOnTime AS INT)), 1)               AS on_time_pct,
            ROUND(SUM(s.freight_revenue), 2)                           AS total_revenue,
            ROUND(SUM(CASE WHEN s.IsOnTime IS NOT NULL THEN s.freight_revenue END), 2) AS evaluated_revenue
    FROM    {GOLD}.fact_shipments s
    JOIN    {GOLD}.dim_carrier    c ON s.carrier_id = c.carrier_id
    GROUP BY c.carrier_name, c.transport_mode, c.on_time_threshold_pct
    ORDER BY total_revenue DESC
    LIMIT 10
'''))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# A first look at the finished fact table
display(spark.table(f"{GOLD}.fact_shipments").limit(1000))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Step 14 · Known limitations and next steps
# 
# **The Medallion architecture is complete.** Bronze holds the raw data, Silver the cleaned and enriched data, and Gold the star schema. These are the points to review before this goes to production.
# 
# | Topic | Today | Suggested improvement |
# |---|---|---|
# | **Fuel surcharge by mode** | Applied only to modes found in `applied_to_modes` (Step 6.2). | Confirm the rule with the data owner. |
# | **Customer key** | Salted SHA-256 when `KEY_VAULT_URL` is set. Older Delta versions may still hold raw IDs. | Configure Key Vault and `VACUUM` old versions once the retention period allows. |
# | **Duplicate shipments** | One arbitrary copy is kept. | If duplicates can differ, keep the newest using `row_number()` ordered by the ingestion timestamp. |
# | **Rejection reason** | Only the *first* failed rule is recorded. | List every failed rule per row with `concat_ws`. |
# | **Anomaly rules** | The rules check nulls, signs and date order. | Add range checks: unusually large weights, rates far from `avg_freight_rate`, delivery gaps far beyond `estimated_transit_days`. |
# | **Dropped columns** | `delay_reason`, `is_void`, `source_system` and `ingestion_timestamp` are not carried into Silver. | Add `delay_reason` to Silver and Gold if you want to analyse *why* shipments are late. |
# | **Source text quality** | `acquired_by` has `?` characters in the source itself (e.g. `Holdings?S Pvt Ltd`), which the cleaning step cannot repair. | Ask the data owner for the correct values or a clean export. |
# | **Load pattern** | Every run is a full overwrite. | Move to incremental loads (`MERGE`) when volumes grow. |
# | **Orchestration** | Run by hand. | Add this notebook as an activity in `Pipeline_for_dim_tables`, so Bronze → Silver → Gold runs in one schedule. |
# 
# **Next step:** connect Power BI to the Gold tables (Direct Lake), create the relationships shown in Step 10, and build the carrier-performance and revenue report.

