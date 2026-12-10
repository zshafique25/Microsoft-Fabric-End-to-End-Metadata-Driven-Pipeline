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

# PARAMETERS CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!

year_table = "shipments_2025"


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# shoul not pick the data from batch loading

spark.sql(f"""
    INSERT INTO dbo.shipments
    SELECT * FROM dbo.{year_table}
    WHERE shipment_id NOT IN (SELECT shipment_id FROM dbo.shipments)
    """
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC select count(*) from dbo.shipments

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
