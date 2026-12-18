# Databricks notebook source
# Clear both stacked table versions to force re-stacking from source on the
# next sync. Pause the pipeline and review the selection before updating.
# This does not change ingestion, publication or published version fields.

# COMMAND ----------

# MAGIC %run "../helpers/config"

# COMMAND ----------

# MAGIC %run "../helpers/tools_functions"

# COMMAND ----------

if (!exists("is_databricks")) source("helpers/config.r")
if (!is_databricks()) source("helpers/tools_functions.r")

# COMMAND ----------

# "filenames": enter metadata filename values in ids, e.g. c("id_1", "id_2").
# "columns": select stacking surveys with non-missing data in any listed column.
MODE <- "filenames"
ids <- character(0)
columns <- c("industrycat_isic_2", "industrycat_isic_year", "industrycat_isic_2_year", "educat_isced")
DRY_RUN <- TRUE

# COMMAND ----------

if (is_databricks()) {
  sc <- spark_connect(method = "databricks")
  reset_stacked_versions(sc, MODE, ids, columns, DRY_RUN)
}
