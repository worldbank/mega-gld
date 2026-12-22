# Databricks notebook source
# Inspect source conversions and harmonized types without changing metadata or
# production data. This scans every stacking survey. Nothing is written unless
# WRITE_RESULT is TRUE.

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

if (!exists("is_databricks")) source("helpers/config.r")
if (!exists("get_gld_schema")) source("helpers/stacking_schema.r")
if (!exists("check_conversions")) source("helpers/stacking_functions.r")

# COMMAND ----------

#' Validate nonempty identifiers and quote them for a Spark SQL IN clause.
sql_value_list <- function(values) {
  if (!length(values) || anyNA(values) || any(!nzchar(trimws(values)))) {
    stop("Provide at least one identifier and no missing or blank identifiers.")
  }
  paste(vapply(unique(values), spark_string_sql, character(1)), collapse = ", ")
}


#' Read only the metadata needed to review and identify selected surveys.
#'
#' @param sc Spark connection.
#' @param ids Explicit filenames. Omit only when reading all stacking surveys.
metadata_selection <- function(sc, ids) {
  condition <- if (missing(ids)) {
    "CAST(stacking AS INT) = 1"
  } else {
    sprintf("filename IN (%s)", sql_value_list(ids))
  }
  rows <- DBI::dbGetQuery(sc, paste(
    "SELECT filename, table_name, country, year, survey, quarter, classification,",
    "stacked_all_table_version, stacked_ouo_table_version FROM", METADATA_TABLE,
    "WHERE", condition, "ORDER BY filename"
  ))
  if (!missing(ids)) {
    unknown <- setdiff(ids, rows$filename)
    if (length(unknown)) stop("Unknown metadata filenames: ", paste(unknown, collapse = ", "))
  }
  if (anyDuplicated(rows$filename)) stop("Duplicate filenames in metadata selection.")
  rows
}


#' Summarize per-column conversion issues across surveys.
summarize_type_audit <- function(detail) {
  detail %>%
    group_by(column_name) %>%
    summarise(
      string_to_numeric = sum(source_type == "StringType" & target_type != "string"),
      surveys_with_invalid = sum(n_invalid > 0),
      invalid_rows = sum(n_invalid),
      non_integral_in_string = sum(n_non_integral_in_string),
      examples = paste(head(unique(unlist(example_values[n_invalid > 0])), 20), collapse = "; "),
      .groups = "drop"
    ) %>%
    arrange(desc(invalid_rows), desc(string_to_numeric), column_name)
}


#' Audit each stacking source separately and compare both physical target schemas.
#'
#' @param sc Spark connection.
#' @return Summary, survey detail and current harmonized type mismatches.
schema_type_audit <- function(sc) {
  schema <- get_gld_schema()
  rows <- metadata_selection(sc)
  if (!nrow(rows)) stop("No stacking surveys found in metadata.")
  differences <- bind_rows(lapply(c(HARMONIZED_ALL, HARMONIZED_OFFICIAL), function(table) {
    types <- spark_column_types(tbl(sc, table))
    schema_type_differences(types, schema) %>% mutate(table_name = table, .before = 1)
  }))
  message("Harmonized type differences:")
  print(differences, n = Inf, width = Inf)
  detail <- bind_rows(lapply(seq_len(nrow(rows)), function(i) {
    message(sprintf("Auditing %d/%d: %s", i, nrow(rows), rows$table_name[i]))
    src <- tbl(sc, paste0(CSC_SCHEMA, ".", rows$table_name[i]))
    check_conversions(src, schema) %>%
      mutate(filename = rows$filename[i], table_name = rows$table_name[i], .before = 1)
  }))
  summary <- summarize_type_audit(detail)
  detail$example_values <- vapply(detail$example_values, paste, character(1), collapse = "; ")
  list(summary = summary, detail = detail, differences = differences)
}


#' Check retained values before rewriting, including infinities in old DOUBLE
#' columns. Use the same grouped scan for the post-anti-join row count.
check_retained_conversions <- function(sc, original, change_keys, schema, table_name, job_run_id,
                                       persist = FALSE) {
  kept <- keep_existing_records(original, change_keys, names(schema))
  checks <- conversion_counts(
    group_by(kept, countrycode, year, survname, quarter), schema, spark_column_types(kept)
  )
  counts <- checks$counts
  affected <- rep(FALSE, nrow(counts))
  for (column in names(checks$issues)) {
    affected <- affected | counts[[paste0("affected_", column)]] > 0
  }
  issues <- lapply(which(affected), function(i) {
    key <- counts[i, ]
    item <- list(table_name = table_name, country = key$countrycode, year = key$year,
                 survname = key$survname, quarter = key$quarter)
    conditions <- vapply(c("countrycode", "year", "survname", "quarter"), function(column) {
      sprintf("`%s` <=> %s", column, spark_string_sql(key[[column]]))
    }, character(1))
    survey <- kept %>% filter(!!sql(paste(conditions, collapse = " AND ")))
    log_conversion_issues(sc, item, conversion_detail(survey, checks, i), job_run_id, persist)
  })
  list(n_rows = sum(as.numeric(counts$n_rows)), issues = bind_rows(issues))
}

# COMMAND ----------

# TRUE replaces the previous audit detail table, including example source values,
# and appends retained-value issues to the cast log.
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
# next sync would keep (everything except surveys pending re-stack). Issues are
# written to the cast log (job_run_id NULL) only when WRITE_RESULT is TRUE.
if (is_databricks()) {
  change_keys <- identify_changes(tbl(sc, METADATA_TABLE))
  persist <- isTRUE(WRITE_RESULT)
  if (persist) create_cast_log(sc)
  retained_all <- check_retained_conversions(sc, tbl(sc, HARMONIZED_ALL), change_keys, get_gld_schema(), HARMONIZED_ALL, NA_character_, persist)
  retained_ouo <- check_retained_conversions(sc, tbl(sc, HARMONIZED_OFFICIAL), change_keys, get_gld_schema(), HARMONIZED_OFFICIAL, NA_character_, persist)
  display(bind_rows(retained_all$issues, retained_ouo$issues))
}
