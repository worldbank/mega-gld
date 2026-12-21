# Databricks notebook source
library(dplyr)
library(sparklyr)
library(DBI)

# COMMAND ----------

# MAGIC %run "./stacking_schema"

# COMMAND ----------

# MAGIC %run "./stacking_functions"

# COMMAND ----------

if (!exists("get_gld_schema")) source("helpers/stacking_schema.r")
if (!exists("check_conversions")) source("helpers/stacking_functions.r")

# COMMAND ----------

#' Deep clone ingestion metadata before a manual update.
#'
#' @param sc Spark connection.
#' @return Fully qualified name of the backup table.
backup_metadata_table <- function(sc) {
  backup <- paste0(CSC_SCHEMA, "._ingestion_metadata_bkp_", format(Sys.time(), "%Y%m%d_%H%M%S"))
  DBI::dbExecute(sc, paste("CREATE TABLE", backup, "DEEP CLONE", METADATA_TABLE))
  rows <- DBI::dbGetQuery(sc, paste("SELECT COUNT(*) AS n FROM", backup))
  message("Metadata backup: ", backup, " (", rows$n, " rows)")
  backup
}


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


#' Resolve stacking surveys with actual data in one or more requested columns.
#'
#' @param sc Spark connection.
#' @param columns Column names to look up in the target schema.
#' @return Matching metadata rows, without reading unrelated survey tables.
select_by_columns <- function(sc, columns) {
  rows <- metadata_selection(sc)
  parts <- strsplit(CSC_SCHEMA, ".", fixed = TRUE)[[1]]
  candidates <- DBI::dbGetQuery(sc, sprintf(
    paste("SELECT table_name, column_name FROM %s.information_schema.columns",
          "WHERE table_schema = %s AND lower(column_name) IN (%s)"),
    parts[1], spark_string_sql(parts[2]), sql_value_list(tolower(columns))
  ))
  by_table <- split(candidates$column_name, tolower(candidates$table_name))
  tables <- intersect(tolower(rows$table_name), names(by_table))
  populated <- Filter(function(table_name) {
    src <- tbl(sc, paste0(CSC_SCHEMA, ".", table_name))
    types <- spark_column_types(src)
    predicates <- vapply(by_table[[table_name]], function(column) {
      ref <- paste0("`", gsub("`", "``", column, fixed = TRUE), "`")
      paste("NOT", missing_value_sql(ref, types[[column]]))
    }, character(1))
    found <- src %>%
      filter(!!sql(paste(predicates, collapse = " OR "))) %>%
      transmute(found = 1L) %>%
      head(1) %>%
      collect()
    nrow(found) > 0
  }, tables)
  rows[tolower(rows$table_name) %in% populated, , drop = FALSE]
}


#' Preview a metadata update, then back up and apply it only on explicit opt-in.
#'
#' @param rows Resolved metadata selection.
#' @param assignments Fixed SET clause supplied by the calling notebook.
#' @param dry_run If TRUE, preview only. Never create a backup in preview mode.
update_selected_metadata <- function(sc, rows, assignments, dry_run = TRUE) {
  print(tibble::as_tibble(rows), n = Inf, width = Inf)
  message("Selected ", nrow(rows), " survey(s); Official Use: ",
          sum(rows$classification == OFFICIAL_CLASS, na.rm = TRUE), ". SET ", assignments)
  if (!nrow(rows) || !identical(dry_run, FALSE)) {
    message("No changes made.")
    return(invisible(NULL))
  }
  filenames <- sql_value_list(rows$filename)
  backup_metadata_table(sc)
  DBI::dbExecute(sc, sprintf("UPDATE %s SET %s WHERE filename IN (%s)",
                             METADATA_TABLE, assignments, filenames))
  message("Updated metadata for ", nrow(rows), " survey(s).")
}


#' Clear only the two stacking versions and verify the complete selection.
reset_stacked_versions <- function(sc, mode, ids, columns, dry_run = TRUE) {
  rows <- if (identical(mode, "filenames")) {
    metadata_selection(sc, ids)
  } else if (identical(mode, "columns")) {
    select_by_columns(sc, columns)
  } else {
    stop("MODE must be 'filenames' or 'columns'.")
  }
  update_selected_metadata(
    sc, rows, "stacked_all_table_version = NULL, stacked_ouo_table_version = NULL", dry_run
  )
  if (nrow(rows) && identical(dry_run, FALSE)) {
    updated <- metadata_selection(sc, rows$filename)
    cleared <- sum(is.na(updated$stacked_all_table_version) & is.na(updated$stacked_ouo_table_version))
    if (cleared != nrow(rows)) {
      stop("Stacked version verification failed: ", cleared, " of ", nrow(rows), " rows cleared.")
    }
    message("Verified NULL versions for ", cleared, " survey(s).")
  }
  invisible(rows)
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
check_retained_conversions <- function(sc, original, change_keys, schema, table_name, job_run_id) {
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
    log_conversion_issues(sc, item, conversion_detail(survey, checks, i), job_run_id)
  })
  list(n_rows = sum(as.numeric(counts$n_rows)), issues = bind_rows(issues))
}
