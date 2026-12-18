# Databricks notebook source
# Manual production metadata snapshot. A deep clone consumes storage and is
# never replaced or restored automatically. Pause metadata writers first.

# COMMAND ----------

# MAGIC %run "../helpers/config"

# COMMAND ----------

# MAGIC %run "../helpers/tools_functions"

# COMMAND ----------

if (!exists("is_databricks")) source("helpers/config.r")
if (!is_databricks()) source("helpers/tools_functions.r")

# COMMAND ----------

# Set FALSE to create a new backup.
DRY_RUN <- TRUE

# COMMAND ----------

if (is_databricks()) {
  if (identical(DRY_RUN, FALSE)) {
    sc <- spark_connect(method = "databricks")
    backup <- backup_metadata_table(sc)
  } else {
    message("Would deep clone ", METADATA_TABLE, ". Set DRY_RUN <- FALSE to create the backup.")
  }
}

# COMMAND ----------

# Restore manually only after reviewing the backup name and pausing all writers.
# This replaces current metadata, including any changes made since the backup:
# CREATE OR REPLACE TABLE <METADATA_TABLE> DEEP CLONE <backup>
