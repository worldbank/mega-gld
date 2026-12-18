# Databricks notebook source
# This script processes and stacks GLD harmonized tables
library(sparklyr)
library(dplyr)
library(DBI)

# COMMAND ----------

# MAGIC %run "./helpers/config"

# COMMAND ----------

# MAGIC %run "./helpers/stacking_schema"
# MAGIC

# COMMAND ----------

# MAGIC %run "./helpers/stacking_functions"

# COMMAND ----------

if (!exists("is_databricks")) {
  source("helpers/config.r")
}

if (!is_databricks()) {
  source("helpers/stacking_schema.r")
  source("helpers/stacking_functions.r")
}

# COMMAND ----------

sc <- spark_connect(method = "databricks")

# Configuration
OFFICIAL_CLASS     <- "Official Use"
CONFIDENTIAL_CLASS <- "Confidential"

# Get schema
schema <- get_gld_schema()
dbutils.widgets.text("job_run_id", "")
job_run_id <- dbutils.widgets.get("job_run_id")
if (!nzchar(job_run_id)) job_run_id <- NA_character_

# COMMAND ----------

# Identify which country/year/survey to update
t_step <- Sys.time()
metadata <- tbl(sc, METADATA_TABLE)
validate_metadata_inputs(metadata %>% collect(), "metadata_read")
change_keys <- identify_changes(metadata)

num_changes <- validate_change_detection(change_keys)
if (num_changes == 0) {
    if (exists("IN_DATABRICKS") && IN_DATABRICKS) {
      dbutils.notebook.exit("All tables are up-to-date. No stacking needed.")
    }
    stop("All tables are up-to-date. No stacking needed.")
}
message(sprintf(">> Identify changes: %.1f sec", difftime(Sys.time(), t_step, units = "secs")))

# COMMAND ----------

# Get or create existing harmonized tables
t_step <- Sys.time()

columns_sql <- paste(
  names(schema),
  toupper(unlist(schema)),
  collapse = ", "
)

if (SparkR::tableExists(HARMONIZED_ALL)) {
  harmonized_all <- tbl(sc, HARMONIZED_ALL)
} else {
  create_query <- paste0(
    "CREATE TABLE ", HARMONIZED_ALL,
    " (", columns_sql, ") USING DELTA"
  )
  DBI::dbExecute(sc, create_query)
  harmonized_all <- tbl(sc, HARMONIZED_ALL)
}

if (SparkR::tableExists(HARMONIZED_OFFICIAL)) {
  harmonized_ouo <- tbl(sc, HARMONIZED_OFFICIAL)
} else {
  create_query <- paste0(
    "CREATE TABLE ", HARMONIZED_OFFICIAL,
    " (", columns_sql, ") USING DELTA"
  )
  DBI::dbExecute(sc, create_query)
  harmonized_ouo <- tbl(sc, HARMONIZED_OFFICIAL)
}
message(sprintf(">> Get/create harmonized tables: %.1f sec", difftime(Sys.time(), t_step, units = "secs")))

# COMMAND ----------

# Remove records that will be updated using anti-join
t_step <- Sys.time()
harmonized_all_cleaned <- remove_records_to_update(harmonized_all, change_keys, schema)
harmonized_ouo_cleaned <- remove_records_to_update(harmonized_ouo, change_keys, schema)
message(sprintf(">> Anti-join cleanup: %.1f sec", difftime(Sys.time(), t_step, units = "secs")))

# COMMAND ----------

# Validate records were removed correctly
t_step <- Sys.time()
update_list <- build_update_list(change_keys)
create_cast_log(sc)
kept_all <- check_retained_conversions(sc, harmonized_all, change_keys, schema, HARMONIZED_ALL, job_run_id)
kept_ouo <- NULL
if (any(vapply(update_list, function(item) isTRUE(item$classification == OFFICIAL_CLASS), logical(1)))) {
  kept_ouo <- check_retained_conversions(sc, harmonized_ouo, change_keys, schema, HARMONIZED_OFFICIAL, job_run_id)
}
validate_record_removal(harmonized_all, harmonized_all_cleaned, change_keys, "HARMONIZED_ALL", kept_all$n_rows)
validate_record_removal(harmonized_ouo, harmonized_ouo_cleaned, change_keys, "HARMONIZED_OFFICIAL", kept_ouo$n_rows)
message("✓ Verified no overlapping records remain in cleaned data")
message(sprintf(">> Validate record removal: %.1f sec", difftime(Sys.time(), t_step, units = "secs")))

# COMMAND ----------

# Process tables that need updating
t_step <- Sys.time()
all_dfs <- list()
ouo_dfs <- list()
cast_issues <- vector("list", length(update_list))

for (i in seq_along(update_list)) {
  item <- update_list[[i]]

  tbl_name <- item$table_name
  classification <- item$classification
  country_val <- item$country
  year_val <- item$year
  survey_val <- item$survname
  quarter_val <- item$quarter

  t_item <- Sys.time()
  message(sprintf("Processing: %s", tbl_name))

  src_df <- tbl(sc, paste0(TARGET_SCHEMA, ".", tbl_name))

  source_types <- spark_column_types(src_df)
  detail <- check_conversions(src_df, schema, source_types)
  cast_issues[[i]] <- log_conversion_issues(sc, item, detail, job_run_id)
  result <- align_dataframe_to_schema(src_df, schema, country_val, survey_val, quarter_val, source_types)
  aligned_df <- result$aligned_df
  extra_cols <- result$extra_cols

  if (length(extra_cols) > 0) {
    message(sprintf(
      "Extra columns ignored: %s for %s %s",
      paste(extra_cols, collapse = ", "),
      country_val,
      year_val
    ))
  }

  all_dfs[[length(all_dfs) + 1]] <- aligned_df
  if (!is.na(classification) && classification == OFFICIAL_CLASS) {
    ouo_dfs[[length(ouo_dfs) + 1]] <- aligned_df
  }
  message(sprintf(">> Processed %s: %.1f sec", tbl_name, difftime(Sys.time(), t_item, units = "secs")))
}
message(sprintf(">> Total processing loop: %.1f sec (%d tables)", difftime(Sys.time(), t_step, units = "secs"), length(update_list)))

# COMMAND ----------

# Validate processing count
validate_processing_count(length(all_dfs), update_list)

# COMMAND ----------

# Batched write HARMONIZED_ALL
t_step <- Sys.time()
batched_write_table(all_dfs, harmonized_all_cleaned, HARMONIZED_ALL, sc)
message(sprintf(">> Write HARMONIZED_ALL: %.1f sec", difftime(Sys.time(), t_step, units = "secs")))

# COMMAND ----------

# Batched write HARMONIZED_OFFICIAL
t_step <- Sys.time()
batched_write_table(ouo_dfs, harmonized_ouo_cleaned, HARMONIZED_OFFICIAL, sc)
message(sprintf(">> Write HARMONIZED_OFFICIAL: %.1f sec", difftime(Sys.time(), t_step, units = "secs")))

# COMMAND ----------

# Update metadata with new stacked versions
t_step <- Sys.time()
metadata_final <- update_metadata_versions(metadata, change_keys,
                                          HARMONIZED_ALL, HARMONIZED_OFFICIAL, sc)
validate_metadata_inputs(metadata_final %>% collect(), "metadata_write")
spark_write_table(metadata_final, METADATA_TABLE, mode = "overwrite")
message(sprintf(">> Update metadata: %.1f sec", difftime(Sys.time(), t_step, units = "secs")))

# COMMAND ----------

# Validate metadata sync
t_step <- Sys.time()
validate_metadata_sync(METADATA_TABLE, change_keys, HARMONIZED_ALL, HARMONIZED_OFFICIAL, sc)
message(sprintf(">> Validate metadata sync: %.1f sec", difftime(Sys.time(), t_step, units = "secs")))

issues <- bind_rows(kept_all$issues, kept_ouo$issues, bind_rows(cast_issues))
message(sprintf(
  "CAST-LOG summary: %d survey(s), %d distinct column(s), %.0f affected rows summed across columns",
  nrow(distinct(issues, countrycode, year, survname, quarter)),
  n_distinct(issues$column_name), sum(issues$n_affected)
))
