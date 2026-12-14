# Databricks notebook source
from pyspark.sql.types import StringType
from pyspark.sql.functions import trim, col
from pyspark.sql.functions import *
import pyspark.sql.functions as F

# COMMAND ----------

df = spark.table("workspace.bronze.crm_cust_info_row")

# COMMAND ----------

df.display()

# COMMAND ----------

for field in df.schema.fields:
    if isinstance(field.dataType, StringType):
        df = df.withColumn(field.name, trim(col(field.name)))

# COMMAND ----------

df = (
    df
    .withColumn(
        "cst_marital_status",
        F.when(F.upper(F.col("cst_marital_status")) == "S", "Single")
         .when(F.upper(F.col("cst_marital_status")) == "M", "Married")
         .otherwise("n/a")
    )
    .withColumn(
        "cst_gndr",
        F.when(F.upper(F.col("cst_gndr")) == "F", "Female")
         .when(F.upper(F.col("cst_gndr")) == "M", "Male")
         .otherwise("n/a")
    )
)
     

# COMMAND ----------


