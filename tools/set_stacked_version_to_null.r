# Databricks notebook source
# Clear both stacked table versions to force re-stacking from source on the
# next sync. Pause the pipeline and review the selection before updating.
# This does not change ingestion, publication or published version fields.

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
