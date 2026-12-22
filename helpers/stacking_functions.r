# Databricks notebook source
# Core data processing functions for GLD stacking pipeline
library(dplyr)
library(sparklyr)

OFFICIAL_CLASS <- "Official Use"

#' Validate that the metadata table meets all expected data quality requirements
#' before entering the stacking pipeline. Stops with an informative error
#' if any check fails.
#'
#' @param df A data.frame (or tibble) to validate.
#' @param caller Name of the calling context, used in error messages.
validate_metadata_inputs <- function(df, caller = "unknown") {
  errors <- character()

  # quarter must be a non-null string ("NA" for annual surveys)
  if ("quarter" %in% names(df) && any(is.na(df$quarter))) {
    errors <- c(errors, "column 'quarter' contains NA values — use the string 'NA' for annual surveys")
  }

  if (length(errors) > 0) {
    stop(
      sprintf("%s: metadata validation failed:\n - %s", caller, paste(errors, collapse = "\n - ")),
      call. = FALSE
    )
  }
}

#' Identify tables that need to be updated based on version changes
#'
#' @param metadata_df DataFrame containing ingestion metadata
#' @return DataFrame with tables that have newer versions
identify_changes <- function(metadata_df) {
  # Detect tables where either stacked version is NULL (not yet in harmonized table)
  # AND table_version is 1 (only process first version)
  change_keys <- metadata_df %>%
    filter(
      stacking & (
        # Case 1: Needs to go into the ALL table
        is.na(stacked_all_table_version) | 
        
        # Case 2: It's an "Official Use" survey and it's missing from the OUO table
        (classification == !!OFFICIAL_CLASS & is.na(stacked_ouo_table_version))
      )
    ) %>%
    select(
      table_name,
      classification,
      countrycode = country,
      year,
      quarter,
      survname = survey,
      table_version,
      stacked_all_table_version,
      stacked_ouo_table_version
    ) %>%
    # EXPLICIT CASTING TO MATCH TARGET TABLE
    mutate(
      year = as.integer(year),
      countrycode = as.character(countrycode),
      survname = as.character(survname),
      quarter = as.character(quarter)
    ) %>%
    distinct()
  
  return(change_keys)
}


#' Build a list of updates from the change keys DataFrame
#'
#' @param change_keys_df DataFrame with tables that need updates
#' @return List of lists, each containing: table_name, classification, country, year, quarter, survey, table_version
build_update_list <- function(change_keys_df) {
  # Collect the data
  change_data <- change_keys_df %>% collect()
  
  update_list <- list()
  
  for (i in seq_len(nrow(change_data))) {
    row <- change_data[i, ]
    
    table_name <- row$table_name
    classification <- row$classification
    country <- row$countrycode
    year <- row$year
    survname <- row$survname
    quarter <- row$quarter
    table_version <- row$table_version
    
    # Add to update list
    update_list[[i]] <- list(
      table_name = table_name,
      classification = classification,
      country = country,
      year = year,
      survname = survname,
      quarter = quarter,
      table_version = table_version
    )
    
    # Log the action
    if (is.na(row$stacked_all_table_version)) {
      message(sprintf(
        "ACTION: Adding BRAND NEW data for %s %s %s %s of the latest version %s",
        country, year, quarter, survname, table_version
      ))
    } else {
      message(sprintf(
        "ACTION: UPDATING existing data for %s %s %s %s with the latest version %s (Newer version detected)",
        country, year, quarter, survname, table_version
      ))
    }
  }
  
  return(update_list)
}


#' Quote a Spark SQL string literal, including untrusted text in log examples.
spark_string_sql <- function(x) {
  if (is.na(x)) return("NULL")
  x <- gsub("\\", "\\\\", as.character(x), fixed = TRUE)
  # Not \' (DBI rejects it as unterminated) or '' (Spark can drop the apostrophe).
  paste0("'", gsub("'", "\\u0027", x, fixed = TRUE), "'")
}


#' Read the exact file version flagged for stacking.
#'
#' All versions of a survey share one table, and each ingestion overwrites it.
#' The current contents may come from another file (e.g. a newer, unclassified
#' version), so read the Delta version recorded for this file at ingestion.
#'
#' @param sc Spark connection.
#' @param item Survey metadata from build_update_list().
#' @return Spark DataFrame of that version.
read_source_version <- function(sc, item) {
  version <- item$table_version
  if (length(version) != 1 || is.na(version)) {
    stop("No table_version in metadata for ", item$table_name, ".", call. = FALSE)
  }
  tbl(sc, sql(sprintf("SELECT * FROM %s.%s VERSION AS OF %d", CSC_SCHEMA, item$table_name, as.integer(version))))
}


#' Get a named vector of Spark types without collecting any data.
spark_column_types <- function(df) {
  vapply(sparklyr::sdf_schema(df), `[[`, character(1), "type")
}


#' Include dynamic string columns in the standard schema.
stacking_targets <- function(schema, columns) {
  dynamic <- setdiff(Filter(is_dynamic_column, columns), names(schema))
  c(schema, setNames(as.list(rep("string", length(dynamic))), dynamic))
}


#' Recognize Stata missing tokens without changing surrounding whitespace on data.
#'
#' @param col_sql Quoted column reference.
missing_token_sql <- function(col_sql) {
  sprintf("(%s IS NULL OR trim(%s) RLIKE r'^\\s*([.][a-z]?)?\\s*$')", col_sql, col_sql)
}


#' Test a source value for missingness before conversion or re-stack selection.
missing_value_sql <- function(col_sql, source_type) {
  if (source_type == "StringType") return(missing_token_sql(col_sql))
  if (source_type %in% c("DoubleType", "FloatType")) {
    return(sprintf("(%s IS NULL OR isnan(%s))", col_sql, col_sql))
  }
  sprintf("(%s IS NULL)", col_sql)
}


#' Build the value and diagnostic predicates together so audit and write agree.
#'
#' @param col_name Source column name.
#' @param source_type Spark type name, or NA for an absent column.
#' @param target_type GLD schema type.
#' @return SQL expressions for the value and any applicable issue predicates.
conversion_rule <- function(col_name, source_type, target_type) {
  x <- paste0("`", gsub("`", "``", col_name, fixed = TRUE), "`")
  target <- toupper(target_type)
  if (!target %in% c("STRING", "INTEGER", "DOUBLE")) {
    stop("Unsupported GLD target type for ", col_name, ": ", target_type)
  }
  if (is.na(source_type) || source_type == "NullType") {
    return(list(value = sprintf("CAST(NULL AS %s)", target)))
  }

  text <- source_type == "StringType"
  floating <- source_type %in% c("DoubleType", "FloatType")
  integral <- source_type %in% c("ByteType", "ShortType", "IntegerType", "LongType")
  if (!text && !floating && !integral && source_type != "BooleanType") {
    stop("Unsupported Spark source type for ", col_name, ": ", source_type)
  }
  cast <- sprintf("CAST(%s AS %s)", x, target)
  if (source_type == "BooleanType") return(list(value = cast))

  missing <- missing_value_sql(x, source_type)
  if (target == "STRING" && !floating) {
    if (integral) return(list(value = cast))
    if (col_name %in% c("countrycode", "survname", "quarter", "year")) {
      return(list(value = x))
    }
    return(list(value = sprintf("CASE WHEN %s THEN NULL ELSE %s END", missing, x)))
  }

  if (integral) {
    if (target == "DOUBLE" || source_type != "LongType") return(list(value = cast))
    valid <- sprintf("%s BETWEEN -2147483648 AND 2147483647", x)
  } else {
    # Promote floats before comparing to INT_MAX, which rounds up in FLOAT.
    d <- if (text) sprintf("try_cast(trim(%s) AS DOUBLE)", x) else sprintf("CAST(%s AS DOUBLE)", x)
    finite <- sprintf("(%s IS NOT NULL AND NOT isnan(%s) AND abs(%s) < CAST('Infinity' AS DOUBLE))", d, d, d)
    if (target == "STRING") {
      # Doubles outside BIGINT range have no fractional bits, but must not overflow.
      outside <- sprintf("(%s < -9223372036854775808D OR %s >= 9223372036854775808D)", d, d)
      whole <- sprintf("%s = floor(%s)", d, d)
      value <- sprintf(paste(
        "CASE WHEN %s THEN NULL WHEN NOT %s THEN %s",
        "WHEN %s THEN format_string('%%.0f', %s)",
        "WHEN %s THEN CAST(CAST(%s AS BIGINT) AS STRING) ELSE %s END"
      ), missing, finite, cast, outside, d, whole, d, cast)
      warning <- sprintf("NOT %s AND NOT (%s AND (%s OR %s))", missing, finite, outside, whole)
      return(list(value = value, missing = missing, non_integral = warning))
    }
    valid <- finite
    cast <- d
    if (target == "INTEGER") {
      valid <- sprintf("%s AND %s BETWEEN -2147483648 AND 2147483647 AND %s = floor(%s)", finite, d, d, d)
      cast <- sprintf("CAST(%s AS INT)", d)
    }
  }

  list(
    value = sprintf("CASE WHEN %s THEN NULL WHEN %s THEN %s ELSE NULL END", missing, valid, cast),
    missing = missing,
    invalid = sprintf("NOT %s AND NOT (%s)", missing, valid)
  )
}


#' Return the ANSI-safe SQL expression for one GLD column.
conversion_sql <- function(col_name, source_type, target_type) {
  conversion_rule(col_name, source_type, target_type)$value
}


#' Return the predicate for non-missing values lost on conversion, or NULL.
invalid_condition_sql <- function(col_name, source_type, target_type) {
  conversion_rule(col_name, source_type, target_type)$invalid
}


#' Align a source DataFrame to the standard schema
#'
#' @param src_df Source DataFrame to align
#' @param schema Target schema (named list with column names and types)
#' @param country_val Country code value to add
#' @param survey_val Survey name value to add
#' @param quarter_val Quarter or literal "NA" for annual surveys.
#' @param source_types Named Spark types shared with the pre-cast check.
#' @param year_val Survey year from metadata. When given, it replaces the
#'   source year so every row is filed under its metadata key (source files can
#'   carry other or missing years, e.g. UGA 2023 UNHS).
#' @return Aligned DataFrame and ignored extra column names.
align_dataframe_to_schema <- function(src_df, schema, country_val, survey_val, quarter_val,
                                      source_types = spark_column_types(src_df),
                                      year_val = NULL) {
  if (!is.null(year_val) && (length(year_val) != 1 || is.na(suppressWarnings(as.integer(year_val))))) {
    stop("year_val must be a single year, got: ", paste(year_val, collapse = ", "), call. = FALSE)
  }
  targets <- stacking_targets(schema, names(source_types))
  literals <- list(countrycode = country_val, survname = survey_val, quarter = quarter_val)
  mutate_exprs <- list()
  for (col_name in names(targets)) {
    literal <- literals[[col_name]]
    mutate_exprs[[col_name]] <- if (col_name == "year" && !is.null(year_val)) {
      sql(sprintf("CAST(%d AS INT)", as.integer(year_val)))
    } else if (!is.null(literal)) {
      sql(sprintf("CAST(%s AS STRING)", spark_string_sql(literal)))
    } else {
      sql(conversion_sql(col_name, source_types[col_name], targets[[col_name]]))
    }
  }
  list(
    aligned_df = src_df %>% mutate(!!!mutate_exprs) %>% select(all_of(names(targets))),
    extra_cols = setdiff(names(source_types), names(targets))
  )
}


#' Retrieve only the most frequent offending values, with deterministic ties.
conversion_examples <- function(src_df, column, condition) {
  top <- src_df %>%
    filter(!!sql(condition)) %>%
    count(!!sym(column), name = "frequency") %>%
    transmute(value = !!sql(sprintf("CAST(`%s` AS STRING)", column)), frequency) %>%
    arrange(desc(frequency), value) %>%
    head(20) %>%
    collect()
  sprintf("%s (%.0f)", top$value, as.numeric(top$frequency))
}


#' Count candidate issues in one pass, optionally grouped by retained survey.
conversion_counts <- function(src_df, schema, source_types) {
  targets <- stacking_targets(schema, names(source_types))
  columns <- intersect(names(targets), names(source_types))
  aggregates <- list(n_rows = sql("COUNT(*)"))
  issues <- list()
  for (column in setdiff(columns, c("countrycode", "year", "survname", "quarter"))) {
    rule <- conversion_rule(column, source_types[[column]], targets[[column]])
    if (is.null(rule$invalid) && is.null(rule$non_integral)) next
    condition <- if (!is.null(rule$invalid)) rule$invalid else rule$non_integral
    issues[[column]] <- list(condition = condition, invalid = !is.null(rule$invalid))
    aggregates[[paste0("missing_", column)]] <- sql(sprintf("COUNT_IF(%s)", rule$missing))
    aggregates[[paste0("affected_", column)]] <- sql(sprintf("COUNT_IF(%s)", condition))
  }

  counts <- src_df %>% summarise(!!!aggregates, .groups = "drop") %>% collect()
  list(counts = counts, issues = issues, targets = targets[columns], types = source_types[columns])
}


#' Expand one survey's aggregate counts and fetch examples only for issues.
conversion_detail <- function(src_df, checks, index = 1L) {
  counts <- checks$counts[index, ]
  columns <- names(checks$targets)
  detail <- tibble::tibble(
    column_name = columns,
    source_type = unname(checks$types),
    target_type = unname(vapply(checks$targets, identity, character(1))),
    n_rows = as.numeric(counts$n_rows), n_missing_tokens = NA_real_,
    n_invalid = 0, n_non_integral_in_string = 0,
    example_values = rep(list(character()), length(columns))
  )
  for (column in names(checks$issues)) {
    i <- match(column, columns)
    detail$n_missing_tokens[i] <- as.numeric(counts[[paste0("missing_", column)]])
    affected <- as.numeric(counts[[paste0("affected_", column)]])
    if (affected == 0) next
    issue <- checks$issues[[column]]
    if (issue$invalid) {
      detail$n_invalid[i] <- affected
    } else {
      detail$n_non_integral_in_string[i] <- affected
    }
    detail$example_values[[i]] <- conversion_examples(src_df, column, issue$condition)
  }
  detail
}


#' Audit a survey before casting, in one aggregate plus one query per issue.
#'
#' @param src_df Unmodified per-survey Spark DataFrame.
#' @param schema Named GLD schema.
#' @param source_types Named Spark types shared with alignment.
#' @return One row per present column. Missing counts are computed for
#'   candidate pairs only. Survey keys supplied by metadata are not converted.
check_conversions <- function(src_df, schema, source_types = spark_column_types(src_df)) {
  conversion_detail(src_df, conversion_counts(src_df, schema, source_types))
}


#' Create the append-only diagnostic table even on a run with no issues.
create_cast_log <- function(sc) {
  DBI::dbExecute(sc, paste0(
    "CREATE TABLE IF NOT EXISTS ", CAST_LOG_TABLE, " (
      logged_at TIMESTAMP, job_run_id STRING, table_name STRING, countrycode STRING,
      year INT, survname STRING, quarter STRING, column_name STRING, source_type STRING,
      target_type STRING, issue STRING, n_rows BIGINT, n_missing_tokens BIGINT,
      n_affected BIGINT, example_values ARRAY<STRING>
    ) USING DELTA"
  ))
}


#' Report and persist a survey's issues before writing either harmonized table.
#'
#' @param sc Spark connection.
#' @param item Survey metadata from build_update_list().
#' @param detail Output of check_conversions().
#' @param job_run_id Databricks job run ID, or NA for a manual run.
#' @param persist FALSE only prints the issues, without writing to the cast log.
#' @return Affected columns and counts for the run summary.
log_conversion_issues <- function(sc, item, detail, job_run_id = NA_character_, persist = TRUE) {
  issues <- detail %>%
    filter(n_invalid > 0 | n_non_integral_in_string > 0) %>%
    mutate(
      countrycode = item$country, year = item$year, survname = item$survname, quarter = item$quarter,
      issue = if_else(n_invalid > 0, "invalid_to_null", "non_integral_in_string"),
      n_affected = n_invalid + n_non_integral_in_string
    )
  if (!nrow(issues)) return(issues)

  selects <- vapply(seq_len(nrow(issues)), function(i) {
    row <- issues[i, ]
    examples <- row$example_values[[1]]
    message(sprintf(
      "CAST-LOG %s %s %s->%s %s=%.0f e.g. %s",
      item$table_name, row$column_name, row$source_type, row$target_type,
      if (row$n_invalid > 0) "invalid" else row$issue, row$n_affected,
      paste(sub("^(.*) (\\([0-9]+\\))$", '"\\1"\\2', examples), collapse = ", ")
    ))
    values <- c(
      vapply(c(job_run_id, item$table_name, item$country), spark_string_sql, character(1)),
      if (is.na(item$year)) "NULL" else sprintf("%d", item$year),
      vapply(c(item$survname, item$quarter, row$column_name, row$source_type,
               row$target_type, row$issue), spark_string_sql, character(1))
    )
    sprintf(
      "SELECT current_timestamp(), %s, %.0f, %.0f, %.0f, array(%s)",
      paste(values, collapse = ", "), row$n_rows, row$n_missing_tokens, row$n_affected,
      paste(vapply(examples, spark_string_sql, character(1)), collapse = ", ")
    )
  }, character(1))
  if (persist) {
    DBI::dbExecute(sc, paste("INSERT INTO", CAST_LOG_TABLE, paste(selects, collapse = " UNION ALL ")))
  }
  issues
}


#' Update metadata with new stacked versions
#'
#' @param metadata_df Original metadata DataFrame
#' @param change_keys_df DataFrame with tables that need updates (includes table_version)
#' @param harmonized_all_table Full table name for harmonized ALL table
#' @param harmonized_ouo_table Full table name for harmonized OUO table
#' @param sc Spark connection
#' @return Updated metadata DataFrame
update_metadata_versions <- function(metadata_df, change_keys_df,
                                    harmonized_all_table, harmonized_ouo_table, sc) {
  new_all_version <- as.integer(get_delta_table_version(harmonized_all_table, sc))
  new_ouo_version <- as.integer(get_delta_table_version(harmonized_ouo_table, sc))
  
  updates_df <- change_keys_df %>%
    select(
      country = countrycode,
      year,
      survey = survname,
      quarter
    ) %>%
    mutate(to_update = 1L)
  
  metadata_final <- metadata_df %>%
    left_join(updates_df, by = c("country", "year", "survey", "quarter")) %>%
    mutate(
      stacked_all_table_version = as.integer(if_else(
        !is.na(to_update),
        new_all_version,
        as.integer(stacked_all_table_version)
      )),
      stacked_ouo_table_version = as.integer(if_else(
        (!is.na(to_update) & classification == "Official Use"),
        new_ouo_version,
        as.integer(stacked_ouo_table_version)
      ))
    ) %>%
    select(-to_update)
  
  return(metadata_final)
}


#' Get the latest version number of a Delta table
#'
#' @param table_name Full table name (e.g., "catalog.schema.table")
#' @param sc Spark connection
#' @return Integer representing the latest version number
get_delta_table_version <- function(table_name, sc) {
  # Split the name by the dots and quote each part individually
  parts <- unlist(strsplit(table_name, "\\."))
  quoted_parts <- paste0("`", parts, "`", collapse = ".")
  
  history_query <- sprintf("DESCRIBE HISTORY %s", quoted_parts)
  
  # Execute
  history <- DBI::dbGetQuery(sc, history_query)
  
  if (nrow(history) == 0) {
    stop(sprintf("No history found for table %s", table_name))
  }
  
  return(max(history$version))
}


#' Validate that changes were detected
#'
#' @param change_keys_df DataFrame with detected changes
#' @return Number of changes detected
validate_change_detection <- function(change_keys_df) {
  num_changes <- change_keys_df %>% count() %>% collect() %>% pull(n)
  
  message(sprintf("Found %d table(s) that need updating", num_changes))
  
  if (num_changes == 0) {
      if (exists("IN_DATABRICKS") && IN_DATABRICKS) {
        dbutils.notebook.exit("All tables are up-to-date. No stacking needed.")
      }
      stop("All tables are up-to-date. No stacking needed.")
  }

    duplicate_check <- change_keys_df %>%
      group_by(countrycode, year, survname, quarter) %>%
      count() %>%
      filter(n > 1) %>%
      collect()
  
    if (nrow(duplicate_check) > 0) {
      message("ERROR: Found duplicate keys in change_keys!")
      message("The following country/year/survname combinations have multiple rows:")
      print(duplicate_check)
      stop("Duplicate keys detected. Each country/year/survname/quarter should appear only once.")
    }
    
    message("✓ Validated: All keys are unique (one row per country/year/survname/quarter)")
    return(TRUE)
  }


#' Find existing columns whose physical Spark type differs from the GLD schema.
schema_type_differences <- function(source_types, schema) {
  columns <- intersect(names(schema), names(source_types))
  actual <- source_types[columns]
  target <- vapply(schema[columns], identity, character(1))
  tibble::tibble(column_name = columns, source_type = unname(actual), target_type = unname(target)) %>%
    filter(tolower(sub("Type$", "", source_type)) != target_type)
}


#' Remove records that are about to be re-stacked from an existing harmonized table
#'
#' Keeps the standard schema columns plus any dynamic columns (subnatid*,
#' gaul_adm*_code) already present in the table. The production table is fully
#' overwritten on each run, so dropping dynamic columns here would NULL them out
#' for every survey that is not re-stacked in the current run.
#'
#' @param harmonized_df Existing harmonized DataFrame
#' @param change_keys_df DataFrame with keys to remove
#' @param expected_cols Character vector of standard schema column names
#' @return DataFrame without the records to update
keep_existing_records <- function(harmonized_df, change_keys_df, expected_cols) {
  existing_dynamic <- setdiff(
    Filter(is_dynamic_column, colnames(harmonized_df)),
    expected_cols
  )

  harmonized_df %>%
    anti_join(
      change_keys_df %>% select(countrycode, year, survname, quarter),
      by = c("countrycode", "year", "survname", "quarter")
    ) %>%
    select(any_of(c(expected_cols, existing_dynamic)))
}


#' Refuse to recast populated columns that may already have lost source data.
#'
#' @param kept Rows remaining after removing every survey in this batch.
#' @param changed Column names with changed physical types.
guard_schema_changes <- function(kept, changed) {
  if (!length(changed)) return(invisible(NULL))
  counts <- setNames(lapply(changed, function(column) {
    expr(sum(if_else(is.na(!!sym(column)), 0L, 1L), na.rm = TRUE))
  }), paste0("populated_", changed))
  by_key <- kept %>%
    group_by(countrycode, year, survname, quarter) %>%
    summarise(!!!counts, .groups = "drop") %>%
    collect()
  affected <- unlist(lapply(changed, function(column) {
    rows <- by_key[by_key[[paste0("populated_", column)]] > 0, ]
    if (!nrow(rows)) return(NULL)
    sprintf("%s: (%s, %s, %s, %s)", column, rows$countrycode, rows$year, rows$survname, rows$quarter)
  }))
  if (length(affected)) {
    stop(
      "Non-NULL values remain in columns changing type. Re-stack these surveys from source ",
      "(tools/set_stacked_version_to_null, or rebuild with ",
      "tools/rebuild_harmonized) (countrycode, year, survname, quarter):\n",
      paste(affected, collapse = "\n"), call. = FALSE
    )
  }
}


#' Remove re-stacked surveys and align retained rows without losing old codes.
#'
#' @param harmonized_df Existing Spark table.
#' @param change_keys_df Keys of surveys being replaced.
#' @param schema Named target schema.
#' @return Retained rows in the new schema, including existing dynamic columns.
remove_records_to_update <- function(harmonized_df, change_keys_df, schema) {
  types <- spark_column_types(harmonized_df)
  kept <- keep_existing_records(harmonized_df, change_keys_df, names(schema))
  changed <- schema_type_differences(types, schema)
  guard_schema_changes(kept, changed$column_name)
  align_dataframe_to_schema(kept, schema, NULL, NULL, NULL, types)$aligned_df
}


#' Validate that records were removed correctly via anti-join
#'
#' @param original_df Original DataFrame before cleaning
#' @param cleaned_df DataFrame after anti-join
#' @param change_keys_df DataFrame with keys to remove
#' @param table_name Name of table for logging
#' @return Number of records removed
validate_record_removal <- function(original_df, cleaned_df, change_keys_df, table_name = "table") {
  # Count records before and after
  original_count <- original_df %>% count() %>% collect() %>% pull(n)
  cleaned_count <- cleaned_df %>% count() %>% collect() %>% pull(n)
  removed_count <- original_count - cleaned_count
  
  message(sprintf("✓ Removed %d record(s) from %s", removed_count, table_name))
  
  # Verify no overlapping records remain
  duplicate_check <- cleaned_df %>%
    inner_join(
      change_keys_df %>% select(countrycode, year, survname, quarter),
      by = c("countrycode", "year", "survname", "quarter")
    ) %>%
    count() %>%
    collect() %>%
    pull(n)
  
  if (duplicate_check > 0) {
    stop(sprintf(
      "ERROR: Found %d record(s) in %s that should have been removed!",
      duplicate_check,
      table_name
    ))
  }
  
  return(removed_count)
}


#' Validate that expected number of tables were processed
#'
#' @param processed_count Actual number of tables processed
#' @param update_list List of updates
#' @return TRUE if validation passes
validate_processing_count <- function(processed_count, update_list) {
  expected_processed <- length(update_list)
  
  if (processed_count != expected_processed) {
    message(sprintf(
      "WARNING: Expected to process %d tables, but processed %d",
      expected_processed,
      processed_count
    ))
    return(FALSE)
  } else {
    message(sprintf("✓ Processed %d table(s) as expected", processed_count))
    return(TRUE)
  }
}


#' Validate that metadata was synchronized correctly
#'
#' @param metadata_table_name Full table name to read metadata from
#' @param change_keys_df DataFrame with expected changes
#' @param harmonized_all_table Full table name for harmonized ALL table
#' @param harmonized_ouo_table Full table name for harmonized OUO table
#' @param sc Spark connection
#' @return TRUE if validation passes, stops with error otherwise
validate_metadata_sync <- function(metadata_table_name, change_keys_df, 
                                  harmonized_all_table, harmonized_ouo_table, sc) {
  # Get the actual Delta table versions
  all_current_version <- get_delta_table_version(harmonized_all_table, sc)
  ouo_current_version <- get_delta_table_version(harmonized_ouo_table, sc)
  
  # Read back the updated metadata
  metadata_check <- tbl(sc, metadata_table_name)
  
  # Collect change_keys first to ensure columns are accessible
  change_keys_collected <- change_keys_df %>%
    select(countrycode, year, survname, quarter) %>%
    collect()
  
  # Join with metadata to verify updates
  validation <- metadata_check %>%
    select(country, year, survey, quarter, stacked_all_table_version, stacked_ouo_table_version) %>%
    mutate(year = as.integer(year)) %>%
    collect() %>%
    inner_join(
      change_keys_collected,
      by = c("country" = "countrycode", "year" = "year", "survey" = "survname", "quarter"="quarter")
    )
  
  # Check that all stacked versions match the actual Delta table versions
  sync_errors <- validation %>%
    filter(
      stacked_all_table_version != all_current_version | 
      stacked_ouo_table_version != ouo_current_version
    )
  
  if (nrow(sync_errors) > 0) {
    message("ERROR: Metadata sync validation failed!")
    message(sprintf("Expected versions - ALL: %d, OUO: %d", all_current_version, ouo_current_version))
    message("The following tables have mismatched versions:")
    print(sync_errors %>% select(country, year, survey, quarter,
                                  stacked_all_table_version, stacked_ouo_table_version))
    stop("Metadata synchronization failed. Please investigate.")
  }
  
  message(sprintf("✓ Metadata sync validated: %d table(s) updated successfully", nrow(validation)))
  message(sprintf("✓ Actual Delta versions - ALL: %d, OUO: %d", all_current_version, ouo_current_version))

  return(TRUE)
}


#' Materialize new DataFrames in batches to temp tables, then union with
#' cleaned existing data for a single atomic overwrite of the production table.
#'
#' @param new_dfs      List of Spark DataFrames to append.
#' @param cleaned_df   Spark DataFrame of existing records (already anti-joined).
#' @param target_table Full production table name.
#' @param sc           Spark connection.
#' @param batch_size   Number of DataFrames per batch.
batched_write_table <- function(new_dfs, cleaned_df, target_table, sc,
                                batch_size = BATCH_SIZE) {
  if (length(new_dfs) == 0) {
    message(sprintf("No new data to write to %s — skipping.", target_table))
    return(invisible(NULL))
  }

  temp_names <- character()
  batches <- split(seq_along(new_dfs), ceiling(seq_along(new_dfs) / batch_size))

  for (b in seq_along(batches)) {
    idx <- batches[[b]]
    tmp_name <- sprintf("tmp_batch_%d", b)
    temp_names <- c(temp_names, tmp_name)

    batch_df <- do.call(sdf_bind_rows, new_dfs[idx])
    spark_write_table(batch_df, tmp_name, mode = "overwrite")
    message(sprintf("  Materialized batch %d/%d (%d tables) -> %s",
                    b, length(batches), length(idx), tmp_name))
  }

  # Read back temp tables and union with cleaned existing data
  all_parts <- list(cleaned_df)
  for (tmp_name in temp_names) {
    all_parts <- c(all_parts, list(tbl(sc, tmp_name)))
  }

  final_df <- do.call(sdf_bind_rows, all_parts)
  spark_write_table(final_df, target_table, mode = "overwrite",
                    options = list("overwriteSchema" = "true"))

  # Clean up temp tables
  for (tmp_name in temp_names) {
    DBI::dbExecute(sc, sprintf("DROP TABLE IF EXISTS %s", tmp_name))
  }
  message(sprintf("  Cleaned up %d temp table(s)", length(temp_names)))
}
