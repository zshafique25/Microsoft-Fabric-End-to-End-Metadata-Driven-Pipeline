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
