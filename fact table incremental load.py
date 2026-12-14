# Databricks notebook source
from pyspark.sql import functions as F
from delta.tables import DeltaTable

# COMMAND ----------

# DBTITLE 1,Bronze layer header
# MAGIC %md
# MAGIC BRONZE LAYER

# COMMAND ----------

# DBTITLE 1,Read incremental files
landing_path = "/Volumes/ecommerce_project_catalog/landing/orders_volume_incremental_load"
processed_path = f"{landing_path}/processed/"

df = (
    spark.read
    .options(header=True, inferSchema=True)
    .csv(f"{landing_path}/*.csv")
    .withColumn("read_timestamp", F.current_timestamp())
    .select("*", "_metadata.file_name", "_metadata.file_size")
)

print("Total Rows: ", df.count())
df.show(5)

# COMMAND ----------

# DBTITLE 1,Append to bronze table
df.write\
 .format("delta") \
 .option("delta.enableChangeDataFeed", "true") \
 .mode("append") \
 .saveAsTable("ecommerce_project_catalog.bronze.bronze_table")

# COMMAND ----------

# DBTITLE 1,Bronze staging header
# MAGIC %md
# MAGIC Staging table to process just the arrived incremental data

# COMMAND ----------

# DBTITLE 1,Write bronze staging table
df.write\
 .format("delta") \
 .option("delta.enableChangeDataFeed", "true") \
 .mode("overwrite") \
 .saveAsTable("ecommerce_project_catalog.bronze.staging_orders")

# COMMAND ----------

# DBTITLE 1,Move files header
# MAGIC %md
# MAGIC Moving files from landing to processed directory

# COMMAND ----------

# DBTITLE 1,Move files to processed
files = dbutils.fs.ls(landing_path)
for file_info in files:
    if file_info.name.endswith(".csv"):
        dbutils.fs.mv(
            file_info.path,
            f"{processed_path}{file_info.name}",
            True
        )

# COMMAND ----------

# DBTITLE 1,Silver layer header
# MAGIC %md
# MAGIC SILVER LAYER

# COMMAND ----------

# DBTITLE 1,Read bronze staging table
df_orders = spark.table("ecommerce_project_catalog.bronze.staging_orders")
df_orders.show(2)

# COMMAND ----------

# DBTITLE 1,Filter null customer_id
df_orders = df_orders.filter(F.col("customer_id").isNotNull())

# COMMAND ----------

# DBTITLE 1,Clean customer_id
df_orders = df_orders.withColumn("customer_id",
                                 F.when(F.col("customer_id").rlike("^[0-9]+$"), F.col("customer_id"))
                                 .otherwise("99999")
                                 .cast("string"))

# COMMAND ----------

# DBTITLE 1,Strip weekday from date
df_orders = df_orders.withColumn(
    "order_placement_date",
    F.regexp_replace(F.col("order_placement_date"), r"^[A-Za-z]+,\s*", "")
)

# COMMAND ----------

# DBTITLE 1,Parse date formats
df_orders = df_orders.withColumn(
    "order_placement_date",
    F.coalesce(
        F.try_to_date("order_placement_date", "yyyy/MM/dd"),
        F.try_to_date("order_placement_date", "dd-MM-yyyy"),
        F.try_to_date("order_placement_date", "dd/MM/yyyy"),
        F.try_to_date("order_placement_date", "MMMM dd, yyyy"),
    )
)

# COMMAND ----------

# DBTITLE 1,Drop duplicates
df_orders = df_orders.dropDuplicates(["order_id", "order_placement_date", "customer_id", "product_id", "order_qty"])

# COMMAND ----------

# DBTITLE 1,Cast product_id to string
df_orders = df_orders.withColumn('product_id', F.col('product_id').cast('string'))

# COMMAND ----------

# DBTITLE 1,Check date range
# check what's the maximum and minimum date
df_orders.agg(
    F.min("order_placement_date").alias("min_date"),
    F.max("order_placement_date").alias("max_date")
).show()

# COMMAND ----------

# DBTITLE 1,Load products dimension
df_products = spark.table("ecommerce_project_catalog.gold.sb_dim_products")
df_products.show(5)

# COMMAND ----------

# DBTITLE 1,Join with products
df_joined = df_orders.join(df_products, on="product_id", how="inner").select(df_orders["*"], df_products["product_code"])

df_joined.show(5)

# COMMAND ----------

# DBTITLE 1,Merge into silver table
if not (spark.catalog.tableExists("ecommerce_project_catalog.sliver.prices_table")):
    df_joined.write.format("delta").option(
        "delta.enableChangeDataFeed", "true"
    ).option("mergeSchema", "true").mode("overwrite").saveAsTable("ecommerce_project_catalog.sliver.prices_table")
else:
    silver_delta = DeltaTable.forName(spark, "ecommerce_project_catalog.sliver.prices_table")
    silver_delta.alias("silver").merge(df_joined.alias("bronze"), "silver.order_placement_date = bronze.order_placement_date AND silver.order_id = bronze.order_id AND silver.product_code = bronze.product_code AND silver.customer_id = bronze.customer_id").whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# COMMAND ----------

# DBTITLE 1,Silver staging header
# MAGIC %md
# MAGIC Staging table for the incremental silver data

# COMMAND ----------

# DBTITLE 1,Write silver staging table
df_joined.write\
 .format("delta") \
 .option("delta.enableChangeDataFeed", "true") \
 .mode("overwrite") \
 .saveAsTable("ecommerce_project_catalog.sliver.staging_orders")

# COMMAND ----------

# DBTITLE 1,Gold layer header
# MAGIC %md
# MAGIC GOLD LAYER

# COMMAND ----------

# DBTITLE 1,Build incremental gold fact
df_silver_staging = spark.table("ecommerce_project_catalog.sliver.staging_orders")

df_gold = (
    df_silver_staging
    .groupBy("order_placement_date", "product_code", "customer_id")
    .agg(F.coalesce(F.sum("order_qty"), F.lit(0)).cast("long").alias("sold_quantity"))
    .withColumnRenamed("order_placement_date", "date")
    .withColumnRenamed("customer_id", "customer_code")
    .withColumn("customer_code", F.col("customer_code").cast("long"))
    .select("date", "product_code", "customer_code", "sold_quantity")
)

df_gold.show(5)

# COMMAND ----------

# DBTITLE 1,Merge into gold fact table
if not (spark.catalog.tableExists("ecommerce_project_catalog.gold.fact_orders_full_load")):
    df_gold.write.format("delta").option(
        "delta.enableChangeDataFeed", "true"
    ).option("mergeSchema", "true").mode("overwrite").saveAsTable("ecommerce_project_catalog.gold.fact_orders_full_load")
else:
    gold_delta = DeltaTable.forName(spark, "ecommerce_project_catalog.gold.fact_orders_full_load")
    gold_delta.alias("gold").merge(df_gold.alias("silver"), "gold.date = silver.date AND gold.product_code = silver.product_code AND gold.customer_code = silver.customer_code").whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# COMMAND ----------

# DBTITLE 1,Parent merge header
# MAGIC %md
# MAGIC Merging with the Parent company
# MAGIC - Note: We want data for monthly level but child data is on daily level

# COMMAND ----------

# DBTITLE 1,Find affected months
df_child = spark.sql("SELECT order_placement_date as date FROM ecommerce_project_catalog.sliver.staging_orders")

incremental_month_df = df_child.select(
    F.trunc("date", "MM").alias("start_month")
).distinct()

incremental_month_df.show()

incremental_month_df.createOrReplaceTempView("incremental_months")

# COMMAND ----------

# DBTITLE 1,Pull affected months from gold
monthly_table = spark.sql("""
    SELECT date, product_code, customer_code, sold_quantity
    FROM ecommerce_project_catalog.gold.fact_orders_full_load sbf
    INNER JOIN incremental_months m
        ON trunc(sbf.date, 'MM') = m.start_month
""")

print("Total Rows: ", monthly_table.count())
monthly_table.show(10)

# COMMAND ----------

# DBTITLE 1,Re-aggregate monthly totals
df_monthly_recalc = (
    monthly_table
    .withColumn("month_start", F.trunc("date", "MM"))
    .groupBy("month_start", "product_code", "customer_code")
    .agg(F.sum("sold_quantity").alias("sold_quantity"))
    .withColumnRenamed("month_start", "date")
)

df_monthly_recalc.show(10, truncate=False)

# COMMAND ----------

# DBTITLE 1,Merge into parent gold table
gold_parent_delta = DeltaTable.forName(spark, "ecommerce_project_catalog.gold.fact_orders")
gold_parent_delta.alias("parent_gold").merge(df_monthly_recalc.alias("child_gold"), "parent_gold.date = child_gold.date AND parent_gold.product_code = child_gold.product_code AND parent_gold.customer_code = child_gold.customer_code").whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# COMMAND ----------

# DBTITLE 1,Cleanup header
# MAGIC %md
# MAGIC CLEANUP

# COMMAND ----------

# DBTITLE 1,Drop bronze staging table
# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS ecommerce_project_catalog.bronze.staging_orders;

# COMMAND ----------

# DBTITLE 1,Drop silver staging table
# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS ecommerce_project_catalog.sliver.staging_orders;