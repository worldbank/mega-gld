# Databricks notebook source
# This notebook is not part of the main pipeline. It can be used to set the "published" flag in _ingestion_metadata to FALSE. As a result, the dataset will be re-published next time the main pipeline runs. 

# COMMAND ----------

# IMPORTANT: To republish microdata files after offline edits, verify the new files have synced to the volume BEFORE setting the "published" flag to FALSE. Republishing before the sync completes will push the old files.

# COMMAND ----------

library(dplyr)
library(sparklyr)
library(DBI)

# COMMAND ----------

# MAGIC %run "../helpers/config"

# COMMAND ----------

# MAGIC %run "../helpers/tools_functions"

# COMMAND ----------

if (!exists("is_databricks")) source("helpers/config.r")
if (!is_databricks()) source("helpers/tools_functions.r")

# COMMAND ----------

# Please enter the ids of the files you wish to republish, as
# ids <- c("id_1", "id_2")

# If you need to republish multiple tables, you may query the _ingestion_metadata table and assign the filename column to ids

ids <- character(0)
DRY_RUN <- TRUE

# COMMAND ----------

if (is_databricks()) {
  sc <- spark_connect(method = "databricks")
  update_selected_metadata(sc, metadata_selection(sc, ids), "published = FALSE", DRY_RUN)
}
