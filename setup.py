# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS ecommerce_project_catalog;
# MAGIC USE CATALOG ecommerce_project_catalog;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce_project_catalog.Bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce_project_catalog.Sliver;
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce_project_catalog.Gold;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP SCHEMA IF EXISTS ecommerce_project_catalog.Bronze CASCADE;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce_project_catalog.Bronze;

# COMMAND ----------

