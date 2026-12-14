# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

df = spark.table("ecommerce_project_catalog.bronze.customers")
df.show(10)

# COMMAND ----------

df_duplicates = df.groupby("customer_id").count().where("count > 1")

# COMMAND ----------

df_duplicates.show()

# COMMAND ----------

df_silver = df.dropDuplicates(['customer_id'])

# COMMAND ----------

df_duplicates = df_silver.groupby("customer_id").count().where("count > 1")
df_duplicates.show()

# COMMAND ----------

display(df_silver.filter(F.col('customer_name') != F.trim(F.col('customer_name'))))

# COMMAND ----------

df_silver = df_silver.withColumn('customer_name',F.trim(F.col('customer_name')))

# COMMAND ----------

df_silver.select("city").distinct().show()

# COMMAND ----------

city_mapping = {
    'Bengaluruu' : 'Bengaluru',
    'Bengalore' : 'Bengaluru',

    'Hyderabadd' :'Hyderabad',
    'Hyderbad' :'Hyderabad',

    'NewDelhee' :'New Delhi',
    'NewDelhi' :'New Delhi',
    'NewDheli' :'New Delhi'
}

allowed = ["Bengaluru","Hyderabad","New Delhi"]

df_silver = (
    df_silver.replace(city_mapping,subset=['city'])
    .withColumn("city", 
                F.when(F.col("city").isNull(),None)
                .when(F.col("city").isin(allowed),F.col("city"))
                .otherwise(None)

                )
)



# COMMAND ----------

df_silver = df_silver.withColumn(
    "customer_name",
    F.when(F.col("customer_name").isNull(),None)
    .otherwise(F.initcap("customer_name"))
)

# COMMAND ----------

df_silver.filter(F.col("city").isNull()).show(truncate=False)

# COMMAND ----------

null_customer_names = ['Sprintx Nutrition','Zenathlete Foods','Primefuel Nutrition','Recovery Lane']
df_silver.filter(F.col("customer_name").isin(null_customer_names)).show(truncate=False)

# COMMAND ----------

df_silver = (
    df_silver
    # Build final customer column: "CustomerName-City" or "CustomerName-Unknown"
    .withColumn(
        "customer",
        F.concat_ws("-", "customer_name", F.coalesce(F.col("city"), F.lit("Unknown")))
    )
    
    # Static attributes aligned with parent data model
    .withColumn("market", F.lit("India"))
    .withColumn("platform", F.lit("Sports Bar"))
    .withColumn("channel", F.lit("Acquisition"))
)

# COMMAND ----------

df_silver.write\
 .format("delta") \
 .option("delta.enableChangeDataFeed", "true") \
 .option("mergeSchema", "true") \
 .mode("overwrite") \
 .saveAsTable("ecommerce_project_catalog.sliver.customers")

# COMMAND ----------

df_silver.show()

# COMMAND ----------

df_gold = df_silver.select("customer_id", "customer_name", "city", "customer", "market", "platform", "channel")

# COMMAND ----------

df_gold.show()

# COMMAND ----------

df_gold.write\
 .format("delta") \
 .option("delta.enableChangeDataFeed", "true") \
 .mode("overwrite") \
 .saveAsTable("ecommerce_project_catalog.sliver.sb_dim_customers")
 

# COMMAND ----------

from delta.tables import DeltaTable

# COMMAND ----------



delta_table = DeltaTable.forName(spark, "ecommerce_project_catalog.gold.dim_customers")
df_child_customers = spark.table("ecommerce_project_catalog.sliver.sb_dim_customers").select(
    F.col("customer_id").alias("customer_code"),
    "customer",
    "market",
    "platform",
    "channel"
)

# COMMAND ----------

delta_table.alias("target").merge(
    source=df_child_customers.alias("source"),
    condition="target.customer_code = source.customer_code"
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# COMMAND ----------

