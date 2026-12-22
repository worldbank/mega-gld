# Databricks notebook source
library(dplyr)
library(stringr)

compute_stacking <- function(df) {

  # Fail fast if quarter has NA values — must be fixed upstream
  if (any(is.na(df$quarter))) {
    stop(
      "compute_stacking: column 'quarter' contains NA values. Fix upstream — use the string 'NA' for annual surveys.",
      call. = FALSE
    )
  }

  base <- df %>%
    mutate(
      stacking = 0L,
      is_panel = str_detect(str_to_lower(as.character(table_name)), "panel"),
      harm_prio = case_when(
        harmonization == "GLD"       ~ 2L,
        harmonization == "GLD-Light" ~ 1L,
        TRUE                         ~ 0L
      ),
      has_classification =
        !is.na(classification) & str_trim(as.character(classification)) != "",
      # Zanzibar and mainland Tanzania are separate surveys sharing the TZA code.
      # Used only to pick winners; country itself is not changed.
      stacking_country = if_else(
        str_detect(filename, "^TZA_\\d{4}_ILFS-ZNZ_"), "ZNZ", as.character(country)
      )
    )

  annual_winners <- base %>%
    filter(
      !is_panel,
      quarter == "NA" | str_trim(as.character(quarter)) == "",
      has_classification
    ) %>%
    group_by(stacking_country, year) %>%
    arrange(desc(harm_prio), desc(M_version), desc(A_version), .by_group = TRUE) %>%
    slice_head(n = 1) %>%
    ungroup() %>%
    transmute(filename, stacking = 1L)

  quarterly_winners <- base %>%
    filter(
      !is_panel,
      quarter != "NA",
      str_trim(as.character(quarter)) != "",
      has_classification
    ) %>%
    group_by(stacking_country, year, quarter) %>%
    arrange(desc(harm_prio), desc(M_version), desc(A_version), .by_group = TRUE) %>%
    slice_head(n = 1) %>%
    ungroup() %>%
    transmute(filename, stacking = 1L)

  base %>%
    left_join(bind_rows(annual_winners, quarterly_winners), by = "filename") %>%
    mutate(stacking = coalesce(stacking.y, stacking.x)) %>%
    select(-stacking.x, -stacking.y, -is_panel, -harm_prio, -has_classification, -stacking_country)
}
