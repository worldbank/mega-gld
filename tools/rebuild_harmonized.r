# Databricks notebook source
# Rebuild both harmonized tables from scratch into *_staging tables, then swap
# them in by renaming. Run manually, cell by cell, in order.
#
#   1. Pause GLD_pipeline in the Jobs UI. Keep it paused until step 7.
#   2. Clone _ingestion_metadata to _ingestion_metadata_staging.
#   3. Clear stacked and published versions in the staging metadata.
#   4. Stack into the *_staging tables, looping over chunks of CHUNK_SIZE
#      surveys. After a crash, re-run the cell: it resumes where it stopped.
#   5. Check the staging tables (read-only).
#   6. Copy permissions, owner and tags from the live tables to staging.
#   7. Swap: live -> *_deprecated, *_staging -> live. Then resume the job.
#   8. Days later, once the daily runs look fine: drop the *_deprecated tables.
#
# Every cell that writes only prints what it would do, unless APPLY is TRUE.
# The live tables are not changed before step 7. Do not use "Run all": review
# step 5 before the swap.
#
# This notebook does not call incremental_sync: incremental_sync reloads
# helpers/config and would write to the live tables. Step 4 runs the same
# steps with the same pipeline functions, passing the staging table names.

# COMMAND ----------

# MAGIC %run "../helpers/config"

# COMMAND ----------

# MAGIC %run "../helpers/stacking_schema"

# COMMAND ----------

# MAGIC %run "../helpers/stacking_functions"

# COMMAND ----------

library(dplyr)
library(sparklyr)
library(DBI)

# COMMAND ----------

# Settings
APPLY      <- FALSE   # FALSE: only previews. Pause GLD_pipeline before setting TRUE.
CHUNK_SIZE <- 50      # Surveys per chunk in step 4: the most a crash can lose.
RUN_LABEL  <- "rebuild_harmonized"  # Recorded as job_run_id in the cast log.

LIVE       <- list(metadata = METADATA_TABLE, all = HARMONIZED_ALL, ouo = HARMONIZED_OFFICIAL)
STAGING    <- lapply(LIVE, paste0, "_staging")
DEPRECATED <- lapply(LIVE, paste0, "_deprecated")

schema <- get_gld_schema()
sc <- spark_connect(method = "databricks")

writes_allowed <- function() isTRUE(APPLY)

run_sql <- function(statement) {
  if (writes_allowed()) {
    message("RUN: ", statement)
    DBI::dbExecute(sc, statement)
  } else {
    message("PREVIEW: ", statement)
  }
  invisible(NULL)
}

table_exists <- function(name) SparkR::tableExists(name)

count_pending <- function() {
  if (!table_exists(STAGING$metadata)) return(NA_real_)
  identify_changes(tbl(sc, STAGING$metadata)) %>% count() %>% collect() %>% pull(n)
}

message("Live: ", paste(unlist(LIVE), collapse = ", "))
message("Staging: ", paste(unlist(STAGING), collapse = ", "))
if (!writes_allowed()) message("Preview mode: nothing will be written.")

# COMMAND ----------

# Step 2: clone the live metadata to staging.
if (table_exists(STAGING$metadata)) {
  message(STAGING$metadata, " already exists: not cloning again.")
} else {
  run_sql(paste("CREATE TABLE", STAGING$metadata, "DEEP CLONE", LIVE$metadata))
}

# COMMAND ----------

# Step 3: clear stacked and published versions in the staging metadata, so every
# survey marked for stacking is stacked again and republished afterwards.
# Refuses to run once step 4 has started, because it would reset progress.
started <- table_exists(STAGING$all) &&
  (tbl(sc, STAGING$all) %>% head(1) %>% collect() %>% nrow()) > 0
if (started) {
  stop(STAGING$all, " already has data: step 4 has started. Not clearing versions again.", call. = FALSE)
}
run_sql(paste(
  "UPDATE", STAGING$metadata, "SET",
  "stacked_all_table_version = NULL, stacked_ouo_table_version = NULL,",
  "stacked_all_published = NULL, stacked_ouo_published = NULL"
))
if (writes_allowed()) {
  message("Stacked and published versions cleared; ", count_pending(), " survey(s) pending.")
}

# COMMAND ----------

# Step 4: stack all pending surveys into the staging tables, one chunk at a time.
# Same steps as incremental_sync. The staging metadata is updated after each
# chunk, so finished chunks are kept. After a crash, re-run this cell (if the
# session was lost, first re-run the cells above step 2). Do not repeat steps 2-3.

# Stop before writing anything if two metadata rows describe the same survey.
duplicates <- identify_changes(tbl(sc, STAGING$metadata)) %>%
  collect() %>%
  group_by(countrycode, year, survname, quarter) %>%
  filter(n() > 1) %>%
  ungroup() %>%
  arrange(countrycode, year, survname, quarter)
if (nrow(duplicates)) {
  print(duplicates %>% select(table_name, countrycode, year, survname, quarter), n = Inf)
  stop("Duplicate surveys in the metadata (listed above). Fix them before stacking.", call. = FALSE)
}

repeat {
  t_run <- Sys.time()
  metadata <- tbl(sc, STAGING$metadata)
  validate_metadata_inputs(metadata %>% collect(), "metadata_read")

  # Fix the chunk before anything is written: change_keys is otherwise a lazy
  # query on the metadata, which this step overwrites.
  chunk <- identify_changes(metadata) %>%
    arrange(countrycode, year, survname, quarter) %>%
    head(CHUNK_SIZE) %>%
    collect()
  pending <- count_pending()
  message(nrow(chunk), " survey(s) in this chunk; ", pending, " pending in total.")
  print(chunk %>% select(table_name, countrycode, year, survname, quarter, classification), n = Inf)

  if (!nrow(chunk)) {
    message("Nothing pending: go to step 5.")
    break
  }
  if (!writes_allowed()) {
    message("Preview only (first chunk shown): set APPLY to TRUE to stack.")
    break
  }

  change_keys <- copy_to(sc, chunk, "rebuild_chunk_keys", overwrite = TRUE)

  columns_sql <- paste(names(schema), toupper(unlist(schema)), collapse = ", ")
  for (name in c(STAGING$all, STAGING$ouo)) {
    DBI::dbExecute(sc, paste0("CREATE TABLE IF NOT EXISTS ", name, " (", columns_sql, ") USING DELTA"))
  }
  # Empty on the first chunk. Later, keep the surveys already stacked, minus
  # this chunk in case an earlier run failed before updating the metadata.
  harmonized_all_cleaned <- remove_records_to_update(tbl(sc, STAGING$all), change_keys, schema)
  harmonized_ouo_cleaned <- remove_records_to_update(tbl(sc, STAGING$ouo), change_keys, schema)

  update_list <- build_update_list(change_keys)
  create_cast_log(sc)
  all_dfs <- list()
  ouo_dfs <- list()
  cast_issues <- vector("list", length(update_list))

  for (i in seq_along(update_list)) {
    item <- update_list[[i]]
    message(sprintf("Processing %d/%d: %s", i, length(update_list), item$table_name))
    src_df <- tbl(sc, paste0(CSC_SCHEMA, ".", item$table_name))
    source_types <- spark_column_types(src_df)
    detail <- check_conversions(src_df, schema, source_types)
    cast_issues[[i]] <- log_conversion_issues(sc, item, detail, RUN_LABEL)
    result <- align_dataframe_to_schema(src_df, schema, item$country, item$survname, item$quarter,
                                        source_types, year_val = item$year)
    if (length(result$extra_cols) > 0) {
      message("Extra columns ignored: ", paste(result$extra_cols, collapse = ", "))
    }
    all_dfs[[length(all_dfs) + 1]] <- result$aligned_df
    if (!is.na(item$classification) && item$classification == OFFICIAL_CLASS) {
      ouo_dfs[[length(ouo_dfs) + 1]] <- result$aligned_df
    }
  }

  batched_write_table(all_dfs, harmonized_all_cleaned, STAGING$all, sc)
  batched_write_table(ouo_dfs, harmonized_ouo_cleaned, STAGING$ouo, sc)

  metadata_final <- update_metadata_versions(metadata, change_keys, STAGING$all, STAGING$ouo, sc)
  validate_metadata_inputs(metadata_final %>% collect(), "metadata_write")
  spark_write_table(metadata_final, STAGING$metadata, mode = "overwrite")
  validate_metadata_sync(STAGING$metadata, change_keys, STAGING$all, STAGING$ouo, sc)

  issues <- bind_rows(cast_issues)
  message(sprintf("CAST-LOG summary: %d survey(s), %d column(s), %.0f affected rows",
                  nrow(distinct(issues, countrycode, year, survname, quarter)),
                  n_distinct(issues$column_name), sum(issues$n_affected)))
  still_pending <- count_pending()
  message(sprintf("Chunk done in %.1f min; %s survey(s) still pending.",
                  as.numeric(difftime(Sys.time(), t_run, units = "mins")), still_pending))
  if (still_pending >= pending) {
    stop("The last chunk is still pending after stacking. Check its metadata rows.", call. = FALSE)
  }
}

# COMMAND ----------

# Step 5: checks before the swap (read-only).
message("Pending surveys in staging metadata (expect 0): ", count_pending())

for (key in c("all", "ouo")) {
  message("Surveys whose row count differs between live and staging ", key, " table:")
  print(DBI::dbGetQuery(sc, paste0(
    "WITH l AS (SELECT countrycode, year, survname, quarter, COUNT(*) n FROM ", LIVE[[key]], " GROUP BY ALL), ",
    "s AS (SELECT countrycode, year, survname, quarter, COUNT(*) n FROM ", STAGING[[key]], " GROUP BY ALL) ",
    "SELECT coalesce(l.countrycode, s.countrycode) countrycode, coalesce(l.year, s.year) year, ",
    "coalesce(l.survname, s.survname) survname, coalesce(l.quarter, s.quarter) quarter, ",
    "l.n live_rows, s.n staging_rows FROM l FULL OUTER JOIN s ON l.countrycode <=> s.countrycode ",
    "AND l.year <=> s.year AND l.survname <=> s.survname AND l.quarter <=> s.quarter ",
    "WHERE NOT (l.n <=> s.n) ORDER BY 1, 2, 3, 4"
  )))
}

# COMMAND ----------

# Step 5b: values set to NULL during the rebuild, from the cast log (read-only).
# Review it before the swap.
print(DBI::dbGetQuery(sc, paste0(
  "SELECT column_name, issue, COUNT(DISTINCT table_name) AS surveys, SUM(n_affected) AS affected_rows ",
  "FROM ", CAST_LOG_TABLE, " WHERE job_run_id = ", spark_string_sql(RUN_LABEL),
  " GROUP BY ALL ORDER BY affected_rows DESC"
)))

# COMMAND ----------

# Step 6: copy table permissions, owner and tags from each live table to its
# staging table. Review the PREVIEW statements before running with APPLY.
# Permissions inherited from the schema or catalog are not copied (they apply
# to the staging tables already).
copy_table_settings <- function(from, to) {
  grants <- DBI::dbGetQuery(sc, paste("SHOW GRANTS ON TABLE", from))
  names(grants) <- tolower(names(grants))
  for (i in seq_len(nrow(grants))) {
    g <- grants[i, ]
    if (toupper(g$objecttype) != "TABLE" || toupper(g$actiontype) == "OWN") next
    run_sql(sprintf("GRANT %s ON TABLE %s TO `%s`", g$actiontype, to, g$principal))
  }

  details <- DBI::dbGetQuery(sc, paste("DESCRIBE TABLE EXTENDED", from))
  owner <- details$data_type[details$col_name == "Owner"]
  if (length(owner) == 1 && nzchar(owner)) run_sql(sprintf("ALTER TABLE %s OWNER TO `%s`", to, owner))

  parts <- strsplit(from, ".", fixed = TRUE)[[1]]
  where <- sprintf("schema_name = %s AND table_name = %s",
                   spark_string_sql(parts[2]), spark_string_sql(parts[3]))
  table_tags <- DBI::dbGetQuery(sc, sprintf(
    "SELECT tag_name, tag_value FROM %s.information_schema.table_tags WHERE %s", parts[1], where))
  for (i in seq_len(nrow(table_tags))) {
    run_sql(sprintf("ALTER TABLE %s SET TAGS (%s = %s)", to,
                    spark_string_sql(table_tags$tag_name[i]), spark_string_sql(table_tags$tag_value[i])))
  }
  column_tags <- DBI::dbGetQuery(sc, sprintf(
    "SELECT column_name, tag_name, tag_value FROM %s.information_schema.column_tags WHERE %s", parts[1], where))
  for (i in seq_len(nrow(column_tags))) {
    run_sql(sprintf("ALTER TABLE %s ALTER COLUMN `%s` SET TAGS (%s = %s)", to, column_tags$column_name[i],
                    spark_string_sql(column_tags$tag_name[i]), spark_string_sql(column_tags$tag_value[i])))
  }
}

for (key in names(LIVE)) {
  message("--- ", LIVE[[key]], " -> ", STAGING[[key]])
  copy_table_settings(LIVE[[key]], STAGING[[key]])
}

# COMMAND ----------

# Step 7: swap. Renames keep each table's history, so the stacked versions in
# the staging metadata stay valid. Resume the job afterwards.
# To roll back before step 8, rename *_deprecated back to the live names.
pending <- count_pending()
if (is.na(pending) || pending > 0) {
  stop("Staging is not complete (", pending, " survey(s) pending). Finish step 4 first.", call. = FALSE)
}
for (key in names(LIVE)) {
  if (!table_exists(STAGING[[key]])) stop(STAGING[[key]], " does not exist.", call. = FALSE)
  if (table_exists(DEPRECATED[[key]])) stop(DEPRECATED[[key]], " already exists.", call. = FALSE)
}
for (key in names(LIVE)) run_sql(paste("ALTER TABLE", LIVE[[key]], "RENAME TO", DEPRECATED[[key]]))
for (key in names(LIVE)) run_sql(paste("ALTER TABLE", STAGING[[key]], "RENAME TO", LIVE[[key]]))
if (writes_allowed()) {
  message("Swapped. Resume GLD_pipeline, and delete the old harmonized .csv.zip files in ",
          CSV_HARMONIZED, " so the new data is exported.")
}

# COMMAND ----------

# Step 8: drop the *_deprecated tables. Run days later, after successful daily
# runs. Unity Catalog can UNDROP a dropped table for 7 days only.
DROP_DEPRECATED <- FALSE

for (key in names(LIVE)) {
  if (!table_exists(DEPRECATED[[key]])) next
  if (isTRUE(DROP_DEPRECATED)) {
    run_sql(paste("DROP TABLE", DEPRECATED[[key]]))
  } else {
    message("Would drop ", DEPRECATED[[key]], " (set DROP_DEPRECATED <- TRUE).")
  }
}
