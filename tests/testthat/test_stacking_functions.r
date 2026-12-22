# Databricks notebook source
suppressPackageStartupMessages({
  library(testthat)
  library(dplyr)
})

# COMMAND ----------

# MAGIC %run "../../helpers/stacking_functions"

# COMMAND ----------

# MAGIC %run "../../helpers/stacking_schema"

# COMMAND ----------

if (!exists("validate_metadata_inputs")) {
  repo_root <- normalizePath(file.path("..", ".."), mustWork = TRUE)
  withr::local_dir(repo_root)
  source(file.path(repo_root, "helpers", "stacking_functions.r"))
  source(file.path(repo_root, "helpers", "stacking_schema.r"))
}

# COMMAND ----------

# Most tests use plain R data frames and run anywhere (CI, local, Databricks).
# Spark conversion and migration tests skip when no connection is available.

# Define the constant used inside identify_changes
OFFICIAL_CLASS <- "Official Use"

# Helper: temporarily replace get_delta_table_version with a stub that returns
# a fixed version number, then restores the original on exit.
with_mocked_delta_version <- function(version, expr) {
  original <- get("get_delta_table_version", envir = .GlobalEnv)
  assign("get_delta_table_version",
         function(table_name, sc) as.integer(version),
         envir = .GlobalEnv)
  on.exit(assign("get_delta_table_version", original, envir = .GlobalEnv))
  force(expr)
}

# COMMAND ----------

# =============================================================================
# Test validate_metadata_inputs
# =============================================================================

test_that("validate_metadata_inputs stops on NA quarter values", {
  df <- data.frame(quarter = c(NA, "Q1", NA, "Q2"), stringsAsFactors = FALSE)
  expect_error(
    validate_metadata_inputs(df, "test"),
    "column 'quarter' contains NA values"
  )
})

test_that("validate_metadata_inputs passes with valid string quarter", {
  df <- data.frame(quarter = c("Q1", "Q2", "NA"), stringsAsFactors = FALSE)
  expect_silent(validate_metadata_inputs(df, "test"))
})

# COMMAND ----------

# =============================================================================
# Test identify_changes function
# =============================================================================

test_that("identify_changes detects new tables (NULL stacked_all_table_version)", {
  # Case 1: stacked_all_table_version is NA => table has never been stacked
  test_metadata <- data.frame(
    table_name = "TEST_2020_LFS_V01_M_V01_A_GLD_ALL",
    classification = "Official Use",
    country = "TST",
    year = "2020",
    survey = "LFS",
    quarter = "NA",
    table_version = 1,
    stacking = 1,
    stacked_all_table_version = NA_integer_,
    stacked_ouo_table_version = NA_integer_,
    stringsAsFactors = FALSE
  )

  changes <- identify_changes(test_metadata)

  expect_equal(nrow(changes), 1)
  expect_equal(changes$table_name, "TEST_2020_LFS_V01_M_V01_A_GLD_ALL")
  expect_equal(changes$countrycode, "TST")
  expect_equal(changes$year, 2020L)
  expect_equal(changes$survname, "LFS")
  expect_equal(changes$quarter, "NA")
  expect_equal(changes$table_version, 1)
})

test_that("identify_changes detects Official Use tables with missing OUO version", {
  # Case 2: stacked_all is set but stacked_ouo is NA for an Official Use survey
  test_metadata <- data.frame(
    table_name = "TEST_2020_LFS_V01_M_V01_A_GLD_ALL",
    classification = "Official Use",
    country = "TST",
    year = "2020",
    survey = "LFS",
    quarter = "NA",
    table_version = 3,
    stacking = 1,
    stacked_all_table_version = 3L,
    stacked_ouo_table_version = NA_integer_,
    stringsAsFactors = FALSE
  )

  changes <- identify_changes(test_metadata)

  expect_equal(nrow(changes), 1)
  expect_equal(changes$table_name, "TEST_2020_LFS_V01_M_V01_A_GLD_ALL")
})

test_that("identify_changes ignores fully up-to-date tables", {
  test_metadata <- data.frame(
    table_name = "TEST_2020_LFS_V01_M_V01_A_GLD_ALL",
    classification = "Official Use",
    country = "TST",
    year = "2020",
    survey = "LFS",
    quarter = "NA",
    table_version = 2,
    stacking = 1,
    stacked_all_table_version = 2L,
    stacked_ouo_table_version = 2L,
    stringsAsFactors = FALSE
  )

  changes <- identify_changes(test_metadata)

  expect_equal(nrow(changes), 0)
})

test_that("identify_changes excludes tables with stacking = 0", {
  test_metadata <- data.frame(
    table_name = "TEST_2020_LFS_V01_M_V01_A_GLD_ALL",
    classification = "Official Use",
    country = "TST",
    year = "2020",
    survey = "LFS",
    quarter = "NA",
    table_version = 1,
    stacking = 0,
    stacked_all_table_version = NA_integer_,
    stacked_ouo_table_version = NA_integer_,
    stringsAsFactors = FALSE
  )

  changes <- identify_changes(test_metadata)

  expect_equal(nrow(changes), 0)
})

test_that("identify_changes handles both Case 1 and Case 2 simultaneously", {
  # Row 1 (2020): ALL is set, OUO is NA, Official Use => Case 2 fires
  # Row 2 (2021): ALL is NA                            => Case 1 fires
  test_metadata <- data.frame(
    table_name = c(
      "TEST_2020_LFS_V01_M_V01_A_GLD_ALL",
      "TEST_2021_LFS_V01_M_V01_A_GLD_ALL"
    ),
    classification = c("Official Use", "Official Use"),
    country = c("TST", "TST"),
    year = c("2020", "2021"),
    survey = c("LFS", "LFS"),
    quarter = c("NA", "NA"),
    table_version = c(3, 3),
    stacking = c(1, 1),
    stacked_all_table_version = c(2L, NA_integer_),
    stacked_ouo_table_version = c(NA_integer_, NA_integer_),
    stringsAsFactors = FALSE
  )

  changes <- identify_changes(test_metadata)

  expect_equal(nrow(changes), 2)
})

test_that("identify_changes handles quarterly surveys correctly", {
  # Two quarterly surveys for the same country-year but different quarters
  test_metadata <- data.frame(
    table_name = c(
      "TEST_2020_LFS-Q1_V01_M_V01_A_GLD_ALL",
      "TEST_2020_LFS-Q2_V01_M_V01_A_GLD_ALL"
    ),
    classification = c("Official Use", "Official Use"),
    country = c("TST", "TST"),
    year = c("2020", "2020"),
    survey = c("LFS", "LFS"),
    quarter = c("Q1", "Q2"),
    table_version = c(1, 1),
    stacking = c(1, 1),
    stacked_all_table_version = c(NA_integer_, NA_integer_),
    stacked_ouo_table_version = c(NA_integer_, NA_integer_),
    stringsAsFactors = FALSE
  )

  changes <- identify_changes(test_metadata)

  expect_equal(nrow(changes), 2)
  expect_true("Q1" %in% changes$quarter)
  expect_true("Q2" %in% changes$quarter)
})

test_that("identify_changes picks up annual and quarterly updates together", {
  # Mixed fixture: annual + Q1 need stacking, Q2 is already up to date
  test_metadata <- data.frame(
    table_name = c(
      "TST_2020_LFS_V01_M_V01_A_GLD_ALL",
      "TST_2020_LFS-Q1_V01_M_V01_A_GLD_ALL",
      "TST_2020_LFS-Q2_V01_M_V01_A_GLD_ALL"
    ),
    classification = c("Official Use", "Official Use", "Official Use"),
    country = c("TST", "TST", "TST"),
    year = c("2020", "2020", "2020"),
    survey = c("LFS", "LFS", "LFS"),
    quarter = c("NA", "Q1", "Q2"),
    table_version = c(1, 1, 1),
    stacking = c(1, 1, 1),
    stacked_all_table_version = c(NA_integer_, NA_integer_, 1L),
    stacked_ouo_table_version = c(NA_integer_, NA_integer_, 1L),
    stringsAsFactors = FALSE
  )

  changes <- identify_changes(test_metadata)

  # Annual and Q1 should be picked up, Q2 should not
  expect_equal(nrow(changes), 2)
  expect_true("NA" %in% changes$quarter)
  expect_true("Q1" %in% changes$quarter)
  expect_false("Q2" %in% changes$quarter)
})

# COMMAND ----------

# =============================================================================
# Test build_update_list function
# =============================================================================

test_that("build_update_list creates proper list structure", {
  test_changes <- data.frame(
    table_name = c(
      "TEST_2020_LFS_V01_M_V01_A_GLD_ALL",
      "TEST_2021_LFS_V01_M_V01_A_GLD_ALL"
    ),
    classification = c("Official Use", "Confidential"),
    countrycode = c("TST", "TST"),
    year = c(2020L, 2021L),
    survname = c("LFS", "LFS"),
    quarter = c("NA", "NA"),
    table_version = c(1, 2),
    stacked_all_table_version = c(NA_integer_, 1L),
    stacked_ouo_table_version = c(NA_integer_, 1L),
    stringsAsFactors = FALSE
  )

  update_list <- build_update_list(test_changes)

  expect_equal(length(update_list), 2)

  expect_equal(update_list[[1]]$table_name, "TEST_2020_LFS_V01_M_V01_A_GLD_ALL")
  expect_equal(update_list[[1]]$classification, "Official Use")
  expect_equal(update_list[[1]]$country, "TST")
  expect_equal(update_list[[1]]$year, 2020L)
  expect_equal(update_list[[1]]$survname, "LFS")
  expect_equal(update_list[[1]]$quarter, "NA")

  expect_equal(update_list[[2]]$table_name, "TEST_2021_LFS_V01_M_V01_A_GLD_ALL")
})

test_that("build_update_list includes quarter for quarterly surveys", {
  test_changes <- data.frame(
    table_name = c(
      "TEST_2020_LFS-Q1_V01_M_V01_A_GLD_ALL",
      "TEST_2020_LFS-Q2_V01_M_V01_A_GLD_ALL"
    ),
    classification = c("Official Use", "Official Use"),
    countrycode = c("TST", "TST"),
    year = c(2020L, 2020L),
    survname = c("LFS", "LFS"),
    quarter = c("Q1", "Q2"),
    table_version = c(1, 1),
    stacked_all_table_version = c(NA_integer_, NA_integer_),
    stacked_ouo_table_version = c(NA_integer_, NA_integer_),
    stringsAsFactors = FALSE
  )

  update_list <- build_update_list(test_changes)

  expect_equal(length(update_list), 2)
  expect_equal(update_list[[1]]$quarter, "Q1")
  expect_equal(update_list[[2]]$quarter, "Q2")
})

test_that("build_update_list handles empty input", {
  test_changes <- data.frame(
    table_name = character(0),
    classification = character(0),
    countrycode = character(0),
    year = integer(0),
    survname = character(0),
    quarter = character(0),
    table_version = integer(0),
    stacked_all_table_version = integer(0),
    stacked_ouo_table_version = integer(0),
    stringsAsFactors = FALSE
  )

  update_list <- build_update_list(test_changes)

  expect_equal(length(update_list), 0)
})

# COMMAND ----------

# =============================================================================
# Test shared conversion rules without Spark
# =============================================================================

test_that("missing tokens are lowercase only, with no trimming of surviving text or keys", {
  missing <- missing_token_sql("`code`")
  expect_match(missing, "`code` IS NULL", fixed = TRUE)
  expect_match(missing, "trim(`code`) RLIKE", fixed = TRUE)
  expect_match(missing, "[.][a-z]?", fixed = TRUE)
  text <- conversion_sql("code", "StringType", "string")
  expect_match(text, missing, fixed = TRUE)
  expect_match(text, "THEN NULL ELSE `code` END", fixed = TRUE)
  expect_null(invalid_condition_sql("code", "StringType", "string"))
  for (key in c("countrycode", "survname", "quarter", "year")) {
    expect_identical(conversion_sql(key, "StringType", "string"), paste0("`", key, "`"))
  }
})

test_that("numeric conversions share validity tests and do not truncate or overflow", {
  for (src in c("StringType", "DoubleType", "FloatType")) {
    for (target in c("integer", "double")) {
      value <- conversion_sql("x", src, target)
      invalid <- invalid_condition_sql("x", src, target)
      for (fragment in c("isnan(", "CAST('Infinity' AS DOUBLE)",
                         if (target == "integer") c("floor(", "BETWEEN -2147483648 AND 2147483647"),
                         if (src == "StringType") "try_cast(trim(`x`) AS DOUBLE)")) {
        expect_match(value, fragment, fixed = TRUE)
        expect_match(invalid, fragment, fixed = TRUE)
      }
      expect_match(invalid, paste("NOT", missing_value_sql("`x`", src)), fixed = TRUE)
      if (target == "integer") expect_match(value, "AS INT) ELSE NULL", fixed = TRUE)
    }
  }
})

test_that("floating codes lose only the integral suffix and warn on fractional values", {
  for (src in c("FloatType", "DoubleType")) {
    rule <- conversion_rule("subnatid1", src, "string")
    expect_match(rule$value, "isnan(`subnatid1`)", fixed = TRUE)
    expect_match(rule$value, "AS BIGINT) AS STRING)", fixed = TRUE)
    expect_match(rule$value, "ELSE CAST(`subnatid1` AS STRING)", fixed = TRUE)
    expect_match(rule$value, ">= 9223372036854775808D", fixed = TRUE)
    expect_match(rule$non_integral, "floor(", fixed = TRUE)
    expect_null(rule$invalid)
  }
})

test_that("integer narrowing is checked; safe casts and missing columns need no diagnostic", {
  for (target in c("integer", "double", "string")) {
    expect_identical(conversion_sql("x", NA_character_, target), sprintf("CAST(NULL AS %s)", toupper(target)))
    for (src in c("ByteType", "ShortType", "IntegerType", "LongType", "BooleanType")) {
      if (src == "LongType" && target == "integer") {
        for (expr in c(conversion_sql("x", src, target), invalid_condition_sql("x", src, target))) {
          expect_match(expr, "`x` BETWEEN -2147483648 AND 2147483647", fixed = TRUE)
        }
      } else {
        expect_identical(conversion_sql("x", src, target), sprintf("CAST(`x` AS %s)", toupper(target)))
        expect_null(invalid_condition_sql("x", src, target))
      }
    }
  }
  expect_error(conversion_sql("x", "DateType", "integer"), "Unsupported Spark source type")
})

# COMMAND ----------

# =============================================================================
# Test align_dataframe_to_schema function
# These tests require a live Spark connection (sc) and are skipped in CI.
# =============================================================================

test_that("align_dataframe_to_schema adds countrycode, survname, and quarter", {
  skip_if(!exists("sc"), "Spark connection (sc) required")
  schema <- get_gld_schema()

  test_df <- copy_to(sc, data.frame(
    year = 2020L, hhid = "001", pid = "001-01",
    stringsAsFactors = FALSE
  ), overwrite = TRUE)

  result <- align_dataframe_to_schema(test_df, schema, "TST", "LFS", "Q1")
  aligned_df <- result$aligned_df %>% collect()

  expect_equal(aligned_df$countrycode[1], "TST")
  expect_equal(aligned_df$survname[1], "LFS")
  expect_equal(aligned_df$quarter[1], "Q1")
})

test_that("align_dataframe_to_schema takes year from metadata, not the source", {
  skip_if(!exists("sc"), "Spark connection (sc) required")
  schema <- get_gld_schema()

  test_df <- copy_to(sc, data.frame(
    year = c(2023L, 2024L, NA_integer_), hhid = "001", pid = c("1", "2", "3"),
    stringsAsFactors = FALSE
  ), overwrite = TRUE)

  aligned <- align_dataframe_to_schema(test_df, schema, "TST", "LFS", "NA",
                                       year_val = 2023L)$aligned_df %>% collect()
  expect_equal(aligned$year, rep(2023L, 3))

  kept <- align_dataframe_to_schema(test_df, schema, NULL, NULL, NULL)$aligned_df %>% collect()
  expect_equal(sort(kept$year, na.last = TRUE), c(2023L, 2024L, NA_integer_))

  expect_error(align_dataframe_to_schema(test_df, schema, "TST", "LFS", "NA", year_val = NA),
               "single year")
})

test_that("align_dataframe_to_schema fills missing columns with NULL", {
  skip_if(!exists("sc"), "Spark connection (sc) required")
  schema <- get_gld_schema()

  test_df <- copy_to(sc, data.frame(
    hhid = "001", pid = "001-01",
    stringsAsFactors = FALSE
  ), overwrite = TRUE)

  result <- align_dataframe_to_schema(test_df, schema, "TST", "LFS", "NA")
  aligned_df <- result$aligned_df %>% collect()

  expect_true(all(names(schema) %in% names(aligned_df)))
  expect_true(is.na(aligned_df$lstatus[1]))
  expect_true(is.na(aligned_df$empstat[1]))
})

test_that("align_dataframe_to_schema identifies extra columns", {
  skip_if(!exists("sc"), "Spark connection (sc) required")
  schema <- get_gld_schema()

  test_df <- copy_to(sc, data.frame(
    hhid = "001", pid = "001-01",
    extra_col1 = "value1", extra_col2 = "value2",
    stringsAsFactors = FALSE
  ), overwrite = TRUE)

  result <- align_dataframe_to_schema(test_df, schema, "TST", "LFS", "NA")

  expect_true("extra_col1" %in% result$extra_cols)
  expect_true("extra_col2" %in% result$extra_cols)
})

test_that("align_dataframe_to_schema preserves dynamic columns", {
  skip_if(!exists("sc"), "Spark connection (sc) required")
  schema <- get_gld_schema()

  test_df <- copy_to(sc, data.frame(
    hhid = "001", pid = "001-01",
    subnatid1 = "Region1", subnatid2 = "District1", gaul_adm1_code = "12345",
    stringsAsFactors = FALSE
  ), overwrite = TRUE)

  result <- align_dataframe_to_schema(test_df, schema, "TST", "LFS", "NA")
  aligned_df <- result$aligned_df %>% collect()

  expect_true("subnatid1" %in% names(aligned_df))
  expect_true("subnatid2" %in% names(aligned_df))
  expect_true("gaul_adm1_code" %in% names(aligned_df))
  expect_equal(aligned_df$subnatid1[1], "Region1")
})

test_that("ANSI conversion preserves codes and counts invalid text separately from missing", {
  skip_if(!exists("sc"), "Spark connection (sc) required")
  DBI::dbExecute(sc, "SET spark.sql.ansi.enabled=true")
  values <- c("", " ", ".", ".a", ".z", " 12 ", "12.0", "12.5", "0100", "C", "3 - Southeast", "NA")
  src <- copy_to(sc, data.frame(
    idx = seq_along(values), i = values, d = values, industrycat_isic_year = values, subnatid1 = values
  ), "test_cast_text", overwrite = TRUE)
  schema <- get_gld_schema()["industrycat_isic_year"]
  schema <- c(schema, list(idx = "integer", i = "integer", d = "double", quarter = "string"))
  stats <- check_conversions(src, schema)
  integer_stats <- filter(stats, column_name == "i")
  expect_equal(integer_stats$n_rows, 12)
  expect_equal(integer_stats$n_missing_tokens, 5)
  expect_equal(integer_stats$n_invalid, 4)
  expect_setequal(integer_stats$example_values[[1]], c("12.5 (1)", "C (1)", "3 - Southeast (1)", "NA (1)"))
  expect_equal(stats$n_invalid[stats$column_name == "d"], 3)
  result <- align_dataframe_to_schema(src, schema, "TST", "LFS", "NA")
  out <- result$aligned_df %>% arrange(idx) %>% collect()
  expect_equal(out$i, c(rep(NA_integer_, 5), 12L, 12L, NA_integer_, 100L, rep(NA_integer_, 3)))
  expect_equal(out$d, c(rep(NA_real_, 5), 12, 12, 12.5, 100, rep(NA_real_, 3)))
  expect_equal(out$industrycat_isic_year, c(rep(NA_character_, 5), values[6:12]))
  expect_equal(out$subnatid1, out$industrycat_isic_year)
  expect_equal(out$quarter, rep("NA", 12))
})

test_that("ANSI conversion handles NaN, infinity, fractional codes and INT overflow", {
  skip_if(!exists("sc"), "Spark connection (sc) required")
  DBI::dbExecute(sc, "SET spark.sql.ansi.enabled=true")
  src <- sparklyr::sdf_sql(sc, paste(
    "SELECT idx, x AS i, x AS d, x AS educat_isced, x AS gaul_adm1_code, y AS long_i FROM VALUES",
    "(1, 100D, 2147483647L), (2, 12.5D, 2147483648L), (3, CAST('NaN' AS DOUBLE), -2147483649L),",
    "(4, NULL, NULL), (5, CAST('Infinity' AS DOUBLE), 0L), (6, CAST('-Infinity' AS DOUBLE), 0L),",
    "(7, 2147483648D, 0L), (8, 1E20D, 0L) AS t(idx, x, y)"
  ))
  schema <- c(get_gld_schema()["educat_isced"],
              list(idx = "integer", i = "integer", d = "double", long_i = "integer"))
  stats <- check_conversions(src, schema)
  expect_equal(stats$n_invalid[match(c("i", "d", "long_i"), stats$column_name)], c(5, 2, 2))
  expect_equal(stats$n_missing_tokens[stats$column_name == "i"], 2)
  codes <- filter(stats, column_name == "educat_isced")
  expect_equal(codes$n_non_integral_in_string, 3)
  expect_true("12.5 (1)" %in% codes$example_values[[1]])
  result <- align_dataframe_to_schema(src, schema, NULL, NULL, NULL)
  out <- result$aligned_df %>% arrange(idx) %>% collect()
  expect_equal(out$i, c(100L, rep(NA_integer_, 7)))
  expect_equal(out$d, c(100, 12.5, rep(NA_real_, 4), 2147483648, 1e20))
  expect_equal(out$educat_isced, c("100", "12.5", NA, NA, "Infinity", "-Infinity",
                                    "2147483648", "100000000000000000000"))
  expect_equal(out$gaul_adm1_code, out$educat_isced)
  expect_equal(out$long_i, c(2147483647L, rep(NA_integer_, 3), rep(0L, 4)))
})

test_that("conversion examples are capped at 20 distinct values, most frequent first", {
  skip_if(!exists("sc"), "Spark connection (sc) required")
  DBI::dbExecute(sc, "SET spark.sql.ansi.enabled=true")
  src <- copy_to(sc, data.frame(i = c(letters, "z", "z", ".Z", " .z ", "\t.a\t")),
                 "test_cast_examples", overwrite = TRUE)
  stats <- check_conversions(src, list(i = "integer"))
  expect_equal(stats$n_missing_tokens, 2)
  expect_equal(stats$n_invalid, 29)
  expect_length(stats$example_values[[1]], 20)
  expect_equal(stats$example_values[[1]][1], "z (3)")
})

# COMMAND ----------

# =============================================================================
# Test remove_records_to_update function
# =============================================================================

test_that("keep_existing_records preserves dynamic columns of records not being updated", {
  expected_cols <- c("countrycode", "year", "survname", "quarter", "hhid")

  existing <- data.frame(
    countrycode = c("AAA", "BBB"), year = c(2020L, 2021L),
    survname = c("LFS", "LFS"), quarter = c("NA", "NA"), hhid = c("001", "002"),
    subnatid1 = c("Region1", "Region2"), subnatid1_prev = c("Old1", "Old2"),
    gaul_adm1_code = c("111", "222"),
    stringsAsFactors = FALSE
  )
  change_keys <- data.frame(
    countrycode = "BBB", year = 2021L, survname = "LFS", quarter = "NA",
    stringsAsFactors = FALSE
  )

  cleaned <- keep_existing_records(existing, change_keys, expected_cols)

  expect_equal(nrow(cleaned), 1)
  expect_equal(cleaned$countrycode, "AAA")
  expect_equal(cleaned$subnatid1, "Region1")
  expect_equal(cleaned$subnatid1_prev, "Old1")
  expect_equal(cleaned$gaul_adm1_code, "111")
})

test_that("keep_existing_records drops non-schema, non-dynamic columns", {
  expected_cols <- c("countrycode", "year", "survname", "quarter", "hhid")

  existing <- data.frame(
    countrycode = "AAA", year = 2020L, survname = "LFS", quarter = "NA", hhid = "001",
    subnatid1 = "Region1", stray_col = "x",
    stringsAsFactors = FALSE
  )
  change_keys <- data.frame(
    countrycode = "BBB", year = 2021L, survname = "LFS", quarter = "NA",
    stringsAsFactors = FALSE
  )

  cleaned <- keep_existing_records(existing, change_keys, expected_cols)

  expect_equal(names(cleaned), c(expected_cols, "subnatid1"))
})

test_that("keep_existing_records works when the table has no dynamic columns", {
  expected_cols <- c("countrycode", "year", "survname", "quarter", "hhid")

  existing <- data.frame(
    countrycode = "AAA", year = 2020L, survname = "LFS", quarter = "NA", hhid = "001",
    stringsAsFactors = FALSE
  )
  change_keys <- data.frame(
    countrycode = "AAA", year = 2020L, survname = "LFS", quarter = "NA",
    stringsAsFactors = FALSE
  )

  cleaned <- keep_existing_records(existing, change_keys, expected_cols)

  expect_equal(nrow(cleaned), 0)
  expect_equal(names(cleaned), expected_cols)
})

test_that("migration guard reports only populated changed columns on retained surveys", {
  types <- c(educat_isced = "DoubleType", industrycat_isic_year = "IntegerType", hhid = "StringType")
  changed <- schema_type_differences(types, get_gld_schema())
  existing <- data.frame(
    countrycode = c("AAA", "BBB"), year = c(2020L, 2021L), survname = "LFS", quarter = c("NA", "Q1"),
    educat_isced = c(NA_real_, 1), industrycat_isic_year = c(100L, NA_integer_), hhid = "001"
  )
  kept <- keep_existing_records(existing, existing[2, ], names(existing))
  err <- expect_error(guard_schema_changes(kept, changed$column_name), "Re-stack these surveys")
  expect_match(conditionMessage(err), "industrycat_isic_year: (AAA, 2020, LFS, NA)", fixed = TRUE)
  expect_false(grepl("educat_isced|BBB|hhid", conditionMessage(err)))
  kept$industrycat_isic_year <- NA_integer_
  expect_silent(guard_schema_changes(kept, changed$column_name))
})

test_that("schema change guard examines only retained rows before normalizing their text", {
  skip_if(!exists("sc"), "Spark connection (sc) required")
  DBI::dbExecute(sc, "SET spark.sql.ansi.enabled=true")
  src <- sparklyr::sdf_sql(sc, paste(
    "SELECT * FROM VALUES ('AAA', 2020, 'LFS', 'NA', 100, ' 000', '1'),",
    "('BBB', 2021, 'LFS', 'Q1', NULL, '.', '.a')",
    "AS t(countrycode, year, survname, quarter, industrycat_isic_year, hhid, subnatid1)"
  ))
  schema <- get_gld_schema()[c("countrycode", "year", "survname", "quarter", "industrycat_isic_year", "hhid")]
  expect_error(remove_records_to_update(src, filter(src, countrycode == "BBB"), schema),
               "Re-stack these surveys[[:print:][:space:]]*industrycat_isic_year: .AAA, 2020, LFS, NA")
  kept <- remove_records_to_update(src, filter(src, countrycode == "AAA"), schema)
  expect_equal(spark_column_types(kept)[["industrycat_isic_year"]], "StringType")
  out <- collect(kept)
  expect_equal(out$countrycode, "BBB")
  expect_true(is.na(out$industrycat_isic_year) && is.na(out$hhid) && is.na(out$subnatid1))
})

# COMMAND ----------

test_that("conversion check ignores source values of keys supplied by metadata", {
  # Capture the aggregates instead of running them, so no Spark is needed.
  captured <- NULL
  rlang::local_bindings(
    summarise = function(.data, ..., .groups) {
      captured <<- names(rlang::list2(...))
      tibble::tibble(n_rows = 1)
    },
    .env = environment(conversion_counts)
  )
  checks <- conversion_counts(
    tibble::tibble(), list(countrycode = "string", year = "integer", age = "integer"),
    c(countrycode = "StringType", year = "StringType", age = "StringType")
  )
  expect_equal(names(checks$issues), "age")
  expect_equal(captured, c("n_rows", "missing_age", "affected_age"))
})

# COMMAND ----------

# =============================================================================
# Test cast logging without connecting to production
# =============================================================================

test_that("quoted literals with apostrophes pass the DBI parser", {
  # sparklyr runs every statement through DBI::sqlInterpolate(), which does not
  # recognize \' as an escape and fails with "Unterminated literal".
  for (value in c("21 - Murang'a", "a'b'c", "A\\B's", "why?name")) {
    statement <- paste("SELECT", spark_string_sql(value))
    expect_equal(as.character(DBI::sqlInterpolate(DBI::ANSI(), statement)), statement)
  }
  expect_equal(spark_string_sql("21 - Murang'a"), "'21 - Murang\\u0027a'")
  expect_equal(spark_string_sql(NA), "NULL")
})

test_that("columns holding text or decimals are not typed as integer", {
  schema <- get_gld_schema()
  expect_equal(schema$migrated_from_code, "string")
  expect_equal(schema$migrated_years, "double")
  expect_equal(schema$vocational_length_l, "double")
  expect_equal(schema$vocational_length_u, "double")
})

test_that("append-only cast log distinguishes invalid values from warnings", {
  detail <- tibble::tibble(
    column_name = c("region", "code", "region"),
    source_type = c("StringType", "DoubleType", "StringType"),
    target_type = c("integer", "string", "integer"),
    n_rows = c(10, 10, 5), n_missing_tokens = c(2, 0, 5),
    n_invalid = c(3, 0, 0), n_non_integral_in_string = c(0, 1, 0),
    example_values = list(c("O'Brien (2)", "A\\B (1)"), "1.5 (1)", character())
  )
  rlang::local_bindings(CAST_LOG_TABLE = "mock_log", .env = environment(log_conversion_issues))
  writes <- character()
  local_mocked_bindings(dbExecute = function(sc, sql) {
    writes <<- c(writes, sql)
  }, .package = "DBI")
  item <- list(table_name = "test", country = "TST", year = 2022L, survname = "LFS", quarter = "NA")
  logged <- suppressMessages(log_conversion_issues(NULL, item, detail[1:2, ]))
  expect_equal(logged$n_affected, c(3, 1))
  expect_equal(logged$issue, c("invalid_to_null", "non_integral_in_string"))
  expect_match(writes, "INSERT INTO mock_log SELECT current_timestamp(), NULL, 'test'", fixed = TRUE)
  expect_match(writes, "array('O\\u0027Brien (2)', 'A\\\\B (1)')", fixed = TRUE)
  expect_equal(nrow(log_conversion_issues(NULL, item, detail[3, ])), 0L)
  expect_length(writes, 1L)

  previewed <- suppressMessages(log_conversion_issues(NULL, item, detail[1:2, ], persist = FALSE))
  expect_equal(previewed, logged)
  expect_length(writes, 1L)
})

# COMMAND ----------

# =============================================================================
# Test update_metadata_versions function
# =============================================================================

test_that("update_metadata_versions updates stacked versions using Delta table version", {
  # get_delta_table_version is stubbed to return 5; sc is not used by the stub.
  with_mocked_delta_version(5, {
    test_metadata <- data.frame(
      table_name = "TEST_2020_LFS_V01_M_V01_A_GLD_ALL",
      classification = "Official Use",
      country = "TST",
      year = 2020L,
      survey = "LFS",
      quarter = "NA",
      table_version = 1L,
      stacked_all_table_version = NA_integer_,
      stacked_ouo_table_version = NA_integer_,
      stringsAsFactors = FALSE
    )

    test_changes <- data.frame(
      countrycode = "TST",
      year = 2020L,
      survname = "LFS",
      quarter = "NA",
      table_version = 1L,
      stringsAsFactors = FALSE
    )

    updated <- update_metadata_versions(
      test_metadata, test_changes,
      "dummy_all_table", "dummy_ouo_table", sc = NULL
    )

    # Both versions should equal the mocked Delta version (5)
    expect_equal(updated$stacked_all_table_version[1], 5L)
    expect_equal(updated$stacked_ouo_table_version[1], 5L)
  })
})

test_that("update_metadata_versions preserves unchanged records", {
  with_mocked_delta_version(5, {
    test_metadata <- data.frame(
      table_name = c(
        "TEST_2020_LFS_V01_M_V01_A_GLD_ALL",
        "TEST_2021_LFS_V01_M_V01_A_GLD_ALL"
      ),
      classification = c("Official Use", "Official Use"),
      country = c("TST", "TST"),
      year = c(2020L, 2021L),
      survey = c("LFS", "LFS"),
      quarter = c("NA", "NA"),
      table_version = c(1L, 2L),
      stacked_all_table_version = c(NA_integer_, 3L),
      stacked_ouo_table_version = c(NA_integer_, 3L),
      stringsAsFactors = FALSE
    )

    # Only request update for the 2020 row
    test_changes <- data.frame(
      countrycode = "TST",
      year = 2020L,
      survname = "LFS",
      quarter = "NA",
      table_version = 1L,
      stringsAsFactors = FALSE
    )

    updated <- update_metadata_versions(
      test_metadata, test_changes,
      "dummy_all_table", "dummy_ouo_table", sc = NULL
    )

    # 2020 row should be updated to the mocked Delta version (5)
    row_2020 <- updated[updated$country == "TST" & updated$year == 2020L, ]
    expect_equal(row_2020$stacked_all_table_version, 5L)

    # 2021 row was not in change_keys and must remain at 3
    row_2021 <- updated[updated$country == "TST" & updated$year == 2021L, ]
    expect_equal(row_2021$stacked_all_table_version, 3L)
    expect_equal(row_2021$stacked_ouo_table_version, 3L)
  })
})

test_that("update_metadata_versions updates annual and quarterly independently", {
  # Metadata has 3 rows: annual, Q1, Q2 — all same country/year/survey
  # Only annual and Q1 are in the change set; Q2 must stay untouched
  with_mocked_delta_version(7, {
    test_metadata <- data.frame(
      table_name = c(
        "TST_2020_LFS_V01_M_V01_A_GLD_ALL",
        "TST_2020_LFS-Q1_V01_M_V01_A_GLD_ALL",
        "TST_2020_LFS-Q2_V01_M_V01_A_GLD_ALL"
      ),
      classification = c("Official Use", "Official Use", "Official Use"),
      country = c("TST", "TST", "TST"),
      year = c(2020L, 2020L, 2020L),
      survey = c("LFS", "LFS", "LFS"),
      quarter = c("NA", "Q1", "Q2"),
      table_version = c(1L, 1L, 1L),
      stacked_all_table_version = c(NA_integer_, NA_integer_, 4L),
      stacked_ouo_table_version = c(NA_integer_, NA_integer_, 4L),
      stringsAsFactors = FALSE
    )

    test_changes <- data.frame(
      countrycode = c("TST", "TST"),
      year = c(2020L, 2020L),
      survname = c("LFS", "LFS"),
      quarter = c("NA", "Q1"),
      table_version = c(1L, 1L),
      stringsAsFactors = FALSE
    )

    updated <- update_metadata_versions(
      test_metadata, test_changes,
      "dummy_all_table", "dummy_ouo_table", sc = NULL
    )

    # Annual and Q1 should be updated to mocked version (7)
    row_annual <- updated[updated$quarter == "NA", ]
    expect_equal(row_annual$stacked_all_table_version, 7L)
    expect_equal(row_annual$stacked_ouo_table_version, 7L)

    row_q1 <- updated[updated$quarter == "Q1", ]
    expect_equal(row_q1$stacked_all_table_version, 7L)
    expect_equal(row_q1$stacked_ouo_table_version, 7L)

    # Q2 must remain at 4 — not touched by the update
    row_q2 <- updated[updated$quarter == "Q2", ]
    expect_equal(row_q2$stacked_all_table_version, 4L)
    expect_equal(row_q2$stacked_ouo_table_version, 4L)
  })
})

# COMMAND ----------

# =============================================================================
# Test validation functions
# =============================================================================

test_that("validate_change_detection returns TRUE when changes are found", {
  test_changes <- data.frame(
    countrycode = c("TST", "TST"),
    year = c(2020L, 2021L),
    survname = c("LFS", "LFS"),
    quarter = c("NA", "NA"),
    stringsAsFactors = FALSE
  )

  result <- suppressMessages(validate_change_detection(test_changes))

  expect_true(result)
})

test_that("validate_change_detection stops when no changes are found", {
  test_empty <- data.frame(
    countrycode = character(0),
    year = integer(0),
    survname = character(0),
    quarter = character(0),
    stringsAsFactors = FALSE
  )

  expect_error(
    suppressMessages(validate_change_detection(test_empty)),
    "All tables are up-to-date"
  )
})

test_that("validate_change_detection allows same country-year-survey with different quarters", {
  # Same country/year/survey but different quarters should NOT be flagged as duplicates
  test_changes <- data.frame(
    countrycode = c("TST", "TST"),
    year = c(2020L, 2020L),
    survname = c("LFS", "LFS"),
    quarter = c("Q1", "Q2"),
    stringsAsFactors = FALSE
  )

  result <- suppressMessages(validate_change_detection(test_changes))

  expect_true(result)
})

test_that("validate_processing_count validates correctly", {
  update_list <- list(
    list(table_name = "TABLE1"),
    list(table_name = "TABLE2"),
    list(table_name = "TABLE3")
  )

  # Processed count matches list length => TRUE
  result <- suppressMessages(validate_processing_count(3, update_list))
  expect_true(result)

  # Processed count does not match => FALSE
  result <- suppressMessages(validate_processing_count(1, update_list))
  expect_false(result)
})

# COMMAND ----------

message("All stacking function tests completed!")
