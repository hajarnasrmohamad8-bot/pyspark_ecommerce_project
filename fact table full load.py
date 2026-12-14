# Databricks notebook source
from pyspark.sql import functions as F
from delta.tables import DeltaTable

# COMMAND ----------

landing_path = "/Volumes/ecommerce_project_catalog/landing/orders_volume"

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


df.write\
 .format("delta") \
 .option("delta.enableChangeDataFeed", "true") \
 .mode("append") \
 .saveAsTable("ecommerce_project_catalog.bronze.bronze_table")


# COMMAND ----------

# MAGIC %md
# MAGIC SILVER LAYER
# MAGIC

# COMMAND ----------

df_orders = spark.table("ecommerce_project_catalog.bronze.bronze_table")
df_orders.show(2)

# COMMAND ----------

df_orders = df_orders.filter(F.col("customer_id").isNotNull())

# COMMAND ----------

df_orders = df_orders.withColumn("customer_id",
                                 F.when(F.col("customer_id").rlike("^[0-9]+$"), F.col("customer_id"))
                                 .otherwise("99999")
                                 .cast("string"))

# COMMAND ----------

df_orders = df_orders.withColumn(
    "order_placement_date",
    F.regexp_replace(F.col("order_placement_date"), r"^[A-Za-z]+,\s*", "")
)

# COMMAND ----------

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

df_orders = df_orders.dropDuplicates(["order_id", "order_placement_date", "customer_id", "product_id", "order_qty"])


# COMMAND ----------

df_orders = df_orders.withColumn('product_id', F.col('product_id').cast('string'))

# COMMAND ----------

df_orders.show(5)

# COMMAND ----------

df_products = spark.table("ecommerce_project_catalog.gold.sb_dim_products")
df_products.show(5)

# COMMAND ----------

df_joined = df_orders.join(df_products, on="product_id", how="inner").select(df_orders["*"], df_products["product_code"])

df_joined.show(5)

# COMMAND ----------

if not (spark.catalog.tableExists("ecommerce_project_catalog.sliver.prices_table")):
    df_joined.write.format("delta").option(
        "delta.enableChangeDataFeed", "true"
    ).option("mergeSchema", "true").mode("overwrite").saveAsTable("ecommerce_project_catalog.sliver.prices_table")
else:
    silver_delta = DeltaTable.forName(spark, "ecommerce_project_catalog.sliver.prices_table")
    silver_delta.alias("silver").merge(df_joined.alias("bronze"), "silver.order_placement_date = bronze.order_placement_date AND silver.order_id = bronze.order_id AND silver.product_code = bronze.product_code AND silver.customer_id = bronze.customer_id").whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# COMMAND ----------

# DBTITLE 1,GOLD LAYER
# MAGIC %md
# MAGIC

# COMMAND ----------

# DBTITLE 1,Build gold fact (daily aggregate by product & customer)
df_silver_prices = spark.table("ecommerce_project_catalog.sliver.prices_table")

df_gold = (
    df_silver_prices
    .groupBy("order_placement_date", "product_code", "customer_id")
    .agg(F.coalesce(F.sum("order_qty"), F.lit(0)).cast("long").alias("sold_quantity"))
    .withColumnRenamed("order_placement_date", "date")
    .withColumnRenamed("customer_id", "customer_code")
    .withColumn("customer_code", F.col("customer_code").cast("long"))
    .select("date", "product_code", "customer_code", "sold_quantity")
)

df_gold.show(5)

# COMMAND ----------

# DBTITLE 1,Load gold fact table (create if missing, else merge)
if not (spark.catalog.tableExists("ecommerce_project_catalog.gold.fact_orders_full_load")):
    df_gold.write.format("delta").option(
        "delta.enableChangeDataFeed", "true"
    ).option("mergeSchema", "true").mode("overwrite").saveAsTable("ecommerce_project_catalog.gold.fact_orders_full_load")
else:
    gold_delta = DeltaTable.forName(spark, "ecommerce_project_catalog.gold.fact_orders_full_load")
    gold_delta.alias("gold").merge(df_gold.alias("silver"), "gold.date = silver.date AND gold.product_code = silver.product_code AND gold.customer_code = silver.customer_code").whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# COMMAND ----------

df_child = spark.table("ecommerce_project_catalog.gold.fact_orders_full_load")

# COMMAND ----------

df_child.show(5)

# COMMAND ----------

df_monthly = (
    df_child
    # 1. Get month start date (e.g., 2025-11-30 → 2025-11-01)
    .withColumn("month_start", F.trunc("date", "MM"))   # or F.date_trunc("month", "date").cast("date")

    # 2.Group at monthly grain by month_start + product_code + customer_code
    .groupBy("month_start", "product_code", "customer_code")
    .agg(
        F.sum("sold_quantity").alias("sold_quantity")
    )

    # 3. Rename month_start back to `date` to match your target schema
    .withColumnRenamed("month_start", "date")
)

df_monthly.show(5, truncate=False)

# COMMAND ----------



# COMMAND ----------

gold_parent_delta = DeltaTable.forName(spark, "ecommerce_project_catalog.gold.fact_orders")
gold_parent_delta.toDF().show(5)

gold_parent_delta.alias("parent_gold").merge(df_monthly.alias("child_gold"), "parent_gold.date = child_gold.date AND parent_gold.product_code = child_gold.product_code AND parent_gold.customer_code = child_gold.customer_code").whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

# COMMAND ----------

