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

# CELL ********************

# MAGIC %%sql
# MAGIC CREATE TABLE dbo.ShipmentsControlTable (
# MAGIC TaskID INT NOT NULL,
# MAGIC SourceTableName VARCHAR(255) NOT NULL,
# MAGIC FilterQuery VARCHAR(1000) NOT NULL,
# MAGIC DestinationTable VARCHAR(255) NOT NULL,
# MAGIC CopyEnable BOOLEAN NOT NULL
# MAGIC )

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC 
# MAGIC INSERT INTO dbo.ShipmentsControlTable (TaskID,SourceTableName,FilterQuery,DestinationTable,CopyEnable)
# MAGIC VALUES (1, 'shipments', "SELECT * FROM dbo.shipments where shipment_id BETWEEN 'SHP0000001' AND 'SHP0001250'", 'shipments', 1),
# MAGIC (2, 'shipments', "SELECT * FROM dbo.shipments where shipment_id BETWEEN 'SHP0001251' AND 'SHP0002500'", 'shipments', 1),
# MAGIC (3, 'shipments', "SELECT * FROM dbo.shipments where shipment_id BETWEEN 'SHP0002501' AND 'SHP0003750'", 'shipments', 1),
# MAGIC (4, 'shipments', "SELECT * FROM dbo.shipments where shipment_id BETWEEN 'SHP0003751' AND 'SHP0005000'", 'shipments', 1)

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAGIC %%sql
# MAGIC select * from dbo.ShipmentsControlTable

# METADATA ********************

# META {
# META   "language": "sparksql",
# META   "language_group": "synapse_pyspark"
# META }
