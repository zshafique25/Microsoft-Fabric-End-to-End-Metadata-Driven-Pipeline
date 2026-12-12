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

# ## **SILVER LAYER - DATA TRANSFORMATION**

# CELL ********************

from pyspark.sql import functions as f
from pyspark.sql.window import Window
import uuid #it is going to generate ids - unique pipeline ids
#path
BRONZE = "Opex_Bronze"
SILVER = "Opex_Silver"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_ship_raw = spark.table("Opex_Bronze.shipments")
display(df_ship_raw)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_car_raw = spark.table("Opex_Bronze.`carriers updated mapping 2026`")
display(df_car_raw)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_ship_raw.dtypes

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_ship_raw.printSchema

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_ship = df_ship_raw.dropDuplicates(["shipment_id"])

bronze_rows = df_ship.count()
df_ship_raw.count()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_car_sla_raw = spark.table("Opex_Bronze.carrier_sla")
display(df_car_sla_raw)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_car = df_car_raw.select(
    "carrier_id",
    "carrier_name",
    "carrier_tier",
    "transport_mode",
    "primary_region",
    f.trim(
        f.regexp_replace(f.col("acquired_by"), r"[^\x20-\x7E]", " ")
    ).alias("acquired_by"),
).dropDuplicates(["carrier_id"])
display(df_car)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# the main rile don't expose customers details
# Either drop the customers details or
# Mask the customer details

df_cust_raw = spark.table("Opex_Bronze.customers")

df_cust = (df_cust_raw
    .select(
        f.sha2(f.col("customer_id").cast("string"), 256).alias("CustomerKey"),
        "customer_id",
        "sector",
        "account_tier",
        "credit_limit",
        f.col("city").alias("customer_city"),
        f.col("state").alias("customer_state"),
    )
    .dropDuplicates(["customer_id"])
)
display(df_cust)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_fuel_raw = spark.table("Opex_Bronze.`fuel charges`")
display(df_fuel_raw)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dftest = df_fuel_raw.groupBy(f.col("period_month")).agg(f.count("*").alias("rows"))
display(dftest)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_fuel = (df_fuel_raw
    .withColumn("Fuel Month", f.col("period_month"))
    .select("Fuel Month", "fuel_surcharge_pct", "diesel_price_usd")
)

display(df_fuel)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_route = spark.table("Opex_Bronze.routes")
display(df_route)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_lane = spark.table("Opex_Bronze.lane_mapping")
display(df_lane)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SHOW TABLES IN Opex_Bronze

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Data Quality Rules:
# Logistics and supply chain domain
# whether the data is valid or not 
# records are valid or not
# Quarantine records / Quarantine data 
# anomaly - range of data / number - deviating from the normal range

reason = (f.when(f.col("shipment_id").isNull(), "NULL_SHIPMENT_ID")
    .when(f.col("weight_kg").isNull() | (f.col("weight_kg")<=0), "INVALID_WEIGHT")
    .when(f.col("freight_revenue").isNull(), "NULL_REVENUE")
    .when(f.col("is_void") == "Y", "VOID_SHIPMENT")
    .when(f.col("actual_delivery")< f.to_date("shipment_date"), "DELIVERED_BEFORE_SHIPPED")
)
df_checked = df_ship.withColumn("RejectionReason", reason)
display(df_checked)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

## Shipment date, Actual Date, Estimated Delivery Date 
## SHipment date - product shipping date. from the warehouse 
## Estimated Delivery Date - Automated Delivery Date - 3-5 days 
## Actual Delivery Date - The Date when customer received the product 
## Delivered on time or not 
## Estimated Delivery Date = Actual Delivery Date 

## 15-10-2026 - Order Date
## 16-10-2026 - Shipment Date 
## 20-10-2026 - Estimated Delivery Date 
## 21-10-2026 - Actual Delivery Date 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Calc 1 · Delivered on or before the promised date? ────────
df_silver = df_checked.withColumn("IsOnTime",
    f.when(f.col("actual_delivery").isNull(), f.lit(None))          # not delivered
     .otherwise(f.col("actual_delivery") <= f.col("estimated_delivery")))
df_silver.select("shipment_status", "estimated_delivery",
            "actual_delivery", "IsOnTime").show(10)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_valid = (df_checked.filter(f.col("RejectionReason").isNull())
 .drop("RejectionReason"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# routes: rename region -> route_region
df_route = (spark.table("Opex_Bronze.routes")
    .select("route_id", "origin_city", "destination_city",
            "distance_miles", "estimated_transit_days", "lane_type",
            f.col("region").alias("route_region"))
    .dropDuplicates(["route_id"]))

display(df_route)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# lane: its region is now the only one
df_lane = (spark.table("Opex_Bronze.lane_mapping")
    .select("route_id", "lane_id", "lane_code", "lane_name",
            "region", "sub_region", "lane_tier", "avg_freight_rate")
    .dropDuplicates(["route_id"]))

display(df_lane)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# join everything onto the valid shipments
df_valid = df_valid.withColumn("Fuel Month", f.date_format("shipment_date", "yyyy-MM"))

df_silver = (df_valid
    .join(df_car_sla_raw, on="carrier_id",  how="left")
    .join(df_route,    on="route_id",    how="left")
    .join(df_lane,     on="route_id",    how="left")
    .join(df_cust,     on="customer_id", how="left")
    .join(df_fuel,     on="Fuel Month",   how="left"))

display(df_silver)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# check: no column name twice
from collections import Counter
dups = [c for c, n in Counter(df_silver.columns).items() if n > 1]
print("Rows after join       :", df_silver.count())
print("Duplicate column names:", dups if dups else "none")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_silver = (df_silver
 .withColumn("IngestionDate", f.current_timestamp())
 .withColumn("SourceFile", f.lit(f"{BRONZE}.shipments"))
 ##.withColumn("PipelineRunID", f.lit(PIPELINE_RUN))
)

df_silver.select("IngestionDate","SourceFile").show(10, False)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_silver.show(1)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df_route)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Carrier master: gives transport_mode, primary_region, AcquiredBy
df_car_raw = spark.table("Opex_Bronze.`carriers updated mapping 2026`")
df_car = (df_car_raw
    .select("carrier_id", "carrier_name", "carrier_tier",
            "transport_mode", "primary_region",
            f.trim(f.regexp_replace(df_car_raw["acquired_by"], "[^\\x20-\\x7E]", " ")).alias("AcquiredBy"))
    .dropDuplicates(["carrier_id"]))

# SLA: only the key + SLA columns (no carrier_name / carrier_tier / sla_id)
df_sla = (spark.table("Opex_Bronze.carrier_sla")
    .select("carrier_id", "on_time_threshold_pct", "max_delay_days",
            "damage_rate_threshold", "penalty_per_breach_usd", "review_frequency")
    .dropDuplicates(["carrier_id"]))

df_car_full = df_car.join(df_sla, on="carrier_id", how="left")
print(df_car_full.columns)   # must include transport_mode, primary_region, AcquiredBy


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_valid = df_valid.withColumn("Fuel Month", f.date_format("shipment_date", "yyyy-MM"))

df_silver = (df_valid
    .join(df_car_full, on="carrier_id",  how="left")
    .join(df_route,    on="route_id",    how="left")
    .join(df_lane,     on="route_id",    how="left")
    .join(df_cust,     on="customer_id", how="left")
    .join(df_fuel,     on="Fuel Month",   how="left"))

print([c for c in ["transport_mode", "primary_region", "AcquiredBy"] if c not in df_silver.columns] or "all present")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_silver_final = df_silver.select(
    # shipment + customer (no PII)
    "shipment_id", "CustomerKey", "shipment_status", "freight_type",
    "origin_port_code", "destination_port_code", "quantity",
    "sector", "account_tier", "credit_limit", "customer_city", "customer_state",
    # carrier + SLA
    "carrier_id", "carrier_name", "carrier_tier", "transport_mode",
    "primary_region", "AcquiredBy", "on_time_threshold_pct", "max_delay_days",
    "penalty_per_breach_usd", "review_frequency",
    # route + lane
    "route_id", "origin_city", "destination_city", "distance_miles",
    "estimated_transit_days", "lane_type", "route_region",
    "lane_id", "lane_code", "lane_name", "region", "sub_region",
    "lane_tier", "avg_freight_rate",
    # dates, amounts, fuel
    f.to_date("shipment_date").alias("shipment_date"),
    f.to_date("estimated_delivery").alias("estimated_delivery"),
    f.to_date("actual_delivery").alias("actual_delivery"),    "weight_kg", "freight_rate", "freight_revenue",
    "fuel_surcharge_pct", "diesel_price_usd",
    # lineage
    f.current_timestamp().alias("IngestionDate"),
    f.lit("Opex_Bronze.shipments").alias("SourceFile"))
    

print("Silver columns:", len(df_silver_final.columns))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(df_silver_final)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

spark.sql("CREATE SCHEMA IF NOT EXISTS Opex_Silver")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_silver_final.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("Opex_Silver.silver_freight_transactions")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC SELECT COUNT(*) FROM Opex_Silver.silver_freight_transactions

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

## Gold Layer 
## Star Schema
## Fact Tables and Dimension tables 
## Normalization - 50-60 columns existing in the silver layer 
## normalized into star schema 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### GOLD LAYER

# CELL ********************

from pyspark.sql import functions as f

df_silver = spark.table("Opex_Silver.silver_freight_transactions")
spark.sql("CREATE SCHEMA IF NOT EXISTS Opex_Gold")
df_silver.count()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

## Carrier, route, customer, shipment

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df_silver_final = df_silver.select(
    # shipment + customer (no PII)
    "shipment_id", "CustomerKey", "shipment_status", "freight_type",
    "origin_port_code", "destination_port_code", "quantity",
    "sector", "account_tier", "credit_limit", "customer_city", "customer_state",
    # carrier + SLA
    "carrier_id", "carrier_name", "carrier_tier", "transport_mode",
    "primary_region", "AcquiredBy", "on_time_threshold_pct", "max_delay_days",
    "penalty_per_breach_usd", "review_frequency",
    # route + lane
    "route_id", "origin_city", "destination_city", "distance_miles",
    "estimated_transit_days", "lane_type", "route_region",
    "lane_id", "lane_code", "lane_name", "region", "sub_region",
    "lane_tier", "avg_freight_rate",
    # dates, amounts, fuel
    "shipment_date", "estimated_delivery", "actual_delivery",
    "weight_kg", "freight_rate", "freight_revenue",
    "fuel_surcharge_pct", "diesel_price_usd",
    # lineage
    f.current_timestamp().alias("IngestionDate"),
    f.lit("Opex_Bronze.shipments").alias("SourceFile"))
    

print("Silver columns:", len(df_silver_final.columns))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dim_carrier = (df_silver
    .select("carrier_id", "carrier_name", "carrier_tier", "transport_mode",
    "primary_region", "AcquiredBy", "on_time_threshold_pct", "max_delay_days",
    "penalty_per_breach_usd", "review_frequency").dropDuplicates(["carrier_id"])


)

dim_carrier.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("Opex_Gold.dim_carrier")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dim_customer = (df_silver
    .select("shipment_id", "CustomerKey", "shipment_status", "freight_type",
    "origin_port_code", "destination_port_code", "quantity",
    "sector", "account_tier", "credit_limit", "customer_city", "customer_state").dropDuplicates(["CustomerKey"])

)

dim_customer.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("Opex_Gold.dim_customer")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

dim_route = (df_silver
    .select("route_id", "origin_city", "destination_city", "distance_miles",
    "estimated_transit_days", "lane_type", "route_region",
    "lane_id", "lane_code", "lane_name", "region", "sub_region",
    "lane_tier", "avg_freight_rate").dropDuplicates(["route_id"])


)

dim_route.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("Opex_Gold.dim_route")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

## Shipment Date, Estimated Delivery Date, Actual Delivery Date 
## Year, month, day
## Quarter 

## Y,Q,M,D  -- 4 , 4, 4, - 12 DATE RELATED COLUMNS - MONTH-YEAR, QUAR, YEAR, DAY-MONTH - 4 COLUMNS , 16COLUMNS 
## MILLION RECORDS - 16M RECORDS 
## 1 BILL - 16B DATE COLUMNS 

## ONE COMMON DATE TABLE THAT SATISFIES Shipment Date, Estimated Delivery Date, Actual Delivery Date IN THE FACT TABLE


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

## CREATE WE NEED TO CREATE DATE TABLE 
## COMPLETELY TYPE CODE 
## VIBE CODING 
## WE ASK THE CHATGPT FOR THE CODE

## DRIVING COLUMNS TO GET DATES INFORMATION 

## MIN SHIPMENT DATE TILL MAX ACTUAL DELIVERY DATE 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as f

df_silver = spark.table("Opex_Silver.silver_freight_transactions")

# 1. first shipment date and last delivery date
dates = df_silver.agg(f.min(f.to_date("shipment_date")).alias("start_date"),
                      f.max("actual_delivery").alias("end_date"))

# 2. one row for every day between them, plus the date parts
dim_date = (dates
    .select(f.explode(f.sequence("start_date", "end_date")).alias("Date"))
    .select(
        f.date_format("Date", "yyyyMMdd").cast("int").alias("DateKey"),
        "Date",
        f.year("Date").alias("Year"),
        f.quarter("Date").alias("Quarter"),
        f.month("Date").alias("Month"),
        f.date_format("Date", "MMMM").alias("MonthName"),
        f.dayofmonth("Date").alias("Day"),
        f.date_format("Date", "EEEE").alias("DayName")))

# 3. save to Opex_Gold
dim_date.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("Opex_Gold.dim_date")

dim_date.count()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# fact_shipments = df_silver.select(
# # keys -> dimensions
# "shipment_id", "carrier_id", "CustomerKey", "route_id",
# # shipment details
# "shipment_status", "freight_type", "origin_port_code", "destination_port_code",
# # dates
# "shipment_date", "estimated_delivery", "actual_delivery",
# # numbers
# "quantity", "weight_kg", "freight_rate", "freight_revenue",
# "fuel_surcharge_pct", "diesel_price_usd",
# # lineage
# "IngestionDate", "SourceFile", "PipelineRunID")
# fact_shipments.write.format("delta").mode("overwrite").option("overwriteSchema", "true") 
# .saveAsTable("Opex_Gold.fact_shipments")
# print("fact_shipments:", fact_shipments.count())

# CELL ********************

fact_shipments = df_silver.select(
    "shipment_id", "carrier_id", "CustomerKey", "route_id",
    "shipment_status", "freight_type", "origin_port_code", "destination_port_code",
    # dates: keep the date, drop the time, so they match dim_date[Date]
    f.to_date("shipment_date").alias("shipment_date"),
    f.to_date("estimated_delivery").alias("estimated_delivery"),
    f.to_date("actual_delivery").alias("actual_delivery"),
    "quantity", "weight_kg", "freight_rate", "freight_revenue",
    "fuel_surcharge_pct", "diesel_price_usd",
    "IngestionDate", "SourceFile")

fact_shipments.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable("Opex_Gold.fact_shipments")
print("fact_shipments:", fact_shipments.count())


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

## TILL HERE WE COMPLETED THE MEDALLION ARCHITECTURE 

## BRONZE - RAW DATA 
## SILVER - COMPLETE DATA TRANSFORMATION
## GOLD   - SCHEMA LEVEL DATA - FACT & DIM TABLE 

## DATA ENGINEERING PART IS COMPLETED 

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.sql("SELECT * FROM Opex_Logistics_Lakehouse.Opex_Gold.fact_shipments LIMIT 1000")
display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
