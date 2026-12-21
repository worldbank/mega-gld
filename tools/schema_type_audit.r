# Databricks notebook source
# Inspect source conversions and harmonized types without changing metadata,
# the cast log or production data. This scans every stacking survey.

# COMMAND ----------

# MAGIC %run "../helpers/config"

# COMMAND ----------

# MAGIC %run "../helpers/tools_functions"

# COMMAND ----------

if (!exists("is_databricks")) source("helpers/config.r")
if (!is_databricks()) source("helpers/tools_functions.r")

# COMMAND ----------

# TRUE replaces the previous audit detail table, including example source values.
WRITE_RESULT <- FALSE

# COMMAND ----------

if (is_databricks()) {
  sc <- spark_connect(method = "databricks")
  audit <- schema_type_audit(sc)
  display(audit$summary)
}

# COMMAND ----------

if (is_databricks()) {
  display(audit$detail)
  if (isTRUE(WRITE_RESULT)) {
    audit_table <- paste0(CSC_SCHEMA, "._schema_type_audit")
    result <- copy_to(sc, audit$detail, "tmp_schema_type_audit", overwrite = TRUE, memory = FALSE)
    spark_write_table(result, audit_table, mode = "overwrite", options = list("overwriteSchema" = "true"))
    message("Saved audit detail to ", audit_table)
  }
}

# COMMAND ----------

# Retained-value check, moved from incremental_sync. Checks the rows that the
# next sync would keep (everything except surveys pending re-stack). Note: like
# in the job, any issues it finds are written to the cast log (job_run_id NULL).
if (is_databricks()) {
  change_keys <- identify_changes(tbl(sc, METADATA_TABLE))
  create_cast_log(sc)
  retained_all <- check_retained_conversions(sc, tbl(sc, HARMONIZED_ALL), change_keys, get_gld_schema(), HARMONIZED_ALL, NA_character_)
  retained_ouo <- check_retained_conversions(sc, tbl(sc, HARMONIZED_OFFICIAL), change_keys, get_gld_schema(), HARMONIZED_OFFICIAL, NA_character_)
  display(bind_rows(retained_all$issues, retained_ouo$issues))
}
