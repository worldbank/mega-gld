# Databricks notebook source
# This notebook is not part of the main pipeline. It can be used to set the stacked versions in _ingestion_metadata to NULL. As a result, the surveys will be re-stacked from source next time the main pipeline runs.

# COMMAND ----------

# IMPORTANT: Pause the pipeline while running this. To rebuild both harmonized tables from scratch, use rebuild_harmonized instead.

# COMMAND ----------

library(dplyr)
library(sparklyr)
library(DBI)

# COMMAND ----------

# MAGIC %run "../helpers/config"

# COMMAND ----------

# Please enter the ids of the files you wish to re-stack, as
# ids <- c("id_1", "id_2")

# If you need to re-stack multiple tables, you may query the _ingestion_metadata table and assign the filename column to ids

ids <- character(0)

# COMMAND ----------

sc <- spark_connect(method = "databricks")

# COMMAND ----------

if (length(ids) == 0) stop("No ids provided")
DBI::dbExecute(sc, paste0("
  UPDATE ", METADATA_TABLE, "
  SET stacked_all_table_version = NULL,
      stacked_ouo_table_version = NULL
  WHERE filename IN (",
  paste(paste0("'", ids, "'"), collapse = ", "),
  ")"
))
