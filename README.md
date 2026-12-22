# mega-gld

[![Run Tests](https://github.com/dime-worldbank/mega-gld/actions/workflows/test.yml/badge.svg)](https://github.com/dime-worldbank/mega-gld/actions/workflows/test.yml)

#### Automation pipeline to onboard the Global Labor Database to the Corporate Data Lake and publish its datasets to the Microdata Library
#### 
The pipeline is organized in three different jobs:
1. Ingestion and Stacking (daily)
2. Publication of individual tables to Microdata Library (monthly) 
3. Publication of stacked tables to Microdata Library (monthly) 

This is a list of all support folders/files/tables:
* The **`_ingestion_metadata table`** is a table that keeps track of which tables have been ingested and published in the Microdata Library, as well as of some dataset-specific metadata. It also stores the path to the dta files and do files that have been associated with that specific ingestion
* All country survey specific metadata is stored in am Excel file on the GLD Sharepoint.
> When a new survey is onboarded to the GLD catalog, the survey should be added in this csv file. 
* Country codes and names are matched using the MEGA table at prd_mega.indicator.country. 
* The folder /Volumes/prd_csc_mega/sgld48/vgld48/Workspace/**json_to_publish**/ contains all json files awaiting publications. 
> These files are created in the ***_json_creation** scripts and deleted once publication is successfully completed in the ***_json_publication** scripts
> Please note that Databricks tables cannot include the character "-" in their name. Therefore, "-" is replaced with "_" 
<br>
<br>

## Scripts
### Ingestion and Stacking Job Scripts
___
**delta_identification:** identifies new tables that need to be ingested. To do so, it crawls the entire Sharepoint library to identify "Data/Harmonized" folders.The new identified tables are added to the __ingestion_metadata_ table. 
This script features the creation of the following __ingestion_metadata_ variables: `filename`, `dta_path`, `country`, `year`, `quarter`, `survey`, `M_version`, `A_version`. These are  metadata fields that can be inferred from the filename. `table_name` is also computed, by removing M_version and A_version from the filename (since each table version is rewritten to the same table)
___
**sharepoint_ingestion:** ingests all new tables to prd_csc_mega.sgld48, either fully or in 5000-line chunks, if the file exceeds 900MB. The script also saves all variable labels as column comments in Databricks. At the end of the ingestion process, the following variables are updated in __ingestion_metadata_ 
- `harmonization` - GLD or GLD Light; 
- `household_level` - TRUE if the dataset contains the hhid variable; 
- `ingested` - TRUE if the ingestion process is successful
- `table_version` - After each table is fully written, the script retrieves the table’s latest Delta version (the maximum version number). This version is stored in the __ingestion_metadata_ table and used for reproducibility, since the tables are overwritten when new versions are ingested.

___
**metadata_parsing:** This scripts populates metadata fields that cannot be inferred from the filename:
1. It identifies the .do file that corresponds to the .dta file ingested, and parses it to extract the description of changes from the previous version to the current one. Both `do_path` and `version_label` are stored in the __ingestion_metadata_ table.
2. It identifies the .txt file "Where is this data from? - Readme.txt" file that corresponds to the .dta file ingested, and parses it to extract the data classification. This is stored as `classification` in the __ingestion_metadata__ table.
It also computes the `stacking` flag (1 if the table is supposed to be stacked in the _gld_harmonized_*_ tables, 0 otherwise).
> The stacking flag identifies which dataset versions should be included for each country–year combination. Only datasets for which the data classification was successfully parsed are eligible to be stacked. For both annual data (by country–year) and quarterly data (by country–year–quarter), the most recent eligible version is stacked; if the latest version does not have a data classification in the __ingestion_metadata_ table, the logic falls back to the next most recent classified version. Panel datasets are always excluded from stacking, all other rows default to stacking = 0, and when multiple harmonization types exist for the same country–year, GLD datasets are preferred over GLD-Light. The Tanzanian ILFS for the mainland and for Zanzibar (`ILFS-ZNZ`) share the TZA country code but cover different areas, so the flag treats them as separate countries and both are stacked.
___
**incremental_sync:** stacks individual country–year survey tables into the consolidated _gld_harmonized_*_ tables. The script:
1. Identifies which tables need to be added or updated by comparing `stacking` flags and existing `stacked_*_table_version` values in the __ingestion_metadata_ table.
2. Reads each flagged file at its recorded Delta version (`table_version`), because all versions of a survey share one table and the latest contents may belong to another version. Checks each source before casting to the [standard schema](helpers/stacking_schema.r). ISIC, ISCO and ISCED codes are text. String targets, including dynamic subnational IDs and GAUL codes, preserve whitespace and leading zeros except for Stata missing tokens (blank, `.`, `.a` through `.z` after trimming), which become NULL. Survey keys are exempt from text cleanup; annual quarters retain the literal `"NA"`. Absent columns are filled with typed NULLs.
3. Removes rows for affected country–year–survey–quarter combinations (anti-join), normalizes retained rows, then writes new data in batches and atomically overwrites each table receiving data. The Official Use table is not rewritten if there are no Official Use surveys in the batch.
4. Records the new Databricks Delta table version in the __ingestion_metadata_ table (`stacked_all_table_version`, `stacked_ouo_table_version`), which is later used to construct version statements for publication.

> Example:
> THA_2021_LFS-Q2_V01_M_V02_A_GLD is ingested in tha_2021_lfs_q2 table, overwriting its content (i.e.THA_2021_LFS-Q2_V01_M_V01_A_GLD). Subsequently, the rows of the _gld_harmonized_*_ table for Thailand 2021 are dropped, and replaced with the new rows from tha_2021_lfs_q2. After the replacement has occurred, the script retrieves the  _gld_harmonized_*_ latest Delta version (the maximum version number). This version is stored in the __ingestion_metadata_ table in the `stacked_ouo_table_version` column and used to compute the version statement in the **harmonized_json_creation** script.

#### Harmonized table destinations

[helpers/config.r](helpers/config.r) defines the two catalog/schema targets:
- `CSC_SCHEMA` (`prd_csc_mega.sgld48`) holds the individual survey tables, `_ingestion_metadata`, and `HARMONIZED_ALL` (`gld_harmonized_all`).
- `OUO_SCHEMA` (`prd_mega.gld`) holds `HARMONIZED_OFFICIAL` (`gld_harmonized_ouo`).

Stacking and the harmonized JSON scripts use the fully qualified `HARMONIZED_ALL` and `HARMONIZED_OFFICIAL` constants. The source and export volume paths remain unchanged.

Changing these destinations does not migrate an existing table. Before running against a new OUO destination, plan the data migration or full rebuild and reconcile the `stacked_ouo_*` metadata with the destination's Delta version history. Incremental sync can exit when metadata reports no changes, or populate only changed surveys in a newly created table.

#### Updating the stacking schema when the data dictionary changes

Before changing a column type, pause the job. Run [schema_type_audit](tools/schema_type_audit.r) to compare source and harmonized types and review conversion issues. The audit is read-only unless `WRITE_RESULT <- TRUE`, which overwrites `_schema_type_audit` and appends any retained-value issues to `_stacking_cast_log`.

To re-stack specific surveys, enter their filenames in [set_stacked_version_to_null](tools/set_stacked_version_to_null.r); it sets their `stacked_all_table_version` and `stacked_ouo_table_version` to NULL in `_ingestion_metadata`, and the next sync stacks them again. To rebuild both harmonized tables from scratch, use [rebuild_harmonized](tools/rebuild_harmonized.r): it stacks into `*_staging` tables from a staging copy of the metadata and swaps them in by renaming, leaving the live tables untouched until the swap. Sync stops if a retained survey still has non-NULL data in a column changing type: re-stack the listed surveys from source rather than converting potentially lossy codes.

Numeric conversions accept only finite values and require whole, in-range values for integers. Before the harmonized writes, `_stacking_cast_log` records counts and up to 20 examples per survey and column for invalid values converted to NULL and non-integral numeric codes preserved as strings. Missing tokens are not errors. Counts are per column, so one record can contribute to several issues. Check the job run ID when comparing retries.

When a new column is added to or removed from the GLD data dictionary, the stacking schema must be updated so the harmonized tables reflect the change. The steps depend on whether the column is **static** (fixed name) or **dynamic** (name contains a numeric index).

**Static columns** — edit `helpers/stacking_schema.r`, `get_gld_schema()`:
- To **add** a column: insert a new entry in the list with the column name and its Spark SQL type (e.g., `new_column = "integer"`).
- To **remove** a column: delete its entry from the list.

**Dynamic columns** (columns whose names follow a pattern with a numeric index, e.g., `subnatid1`, `gaul_adm2_code`) — edit `helpers/stacking_schema.r`:
1. Create a new `is_<name>_column()` helper that uses a regex to match the column name pattern (see `is_subnational_column` and `is_gaul_column` for examples).
2. Update `is_dynamic_column()` to include the new helper with an `||` clause.
<br>
<br>



___
**availability_creation:** creates and keeps up to date the `prd_mega.sgld48.gld_availability` table, which tracks which country/year/survey combinations are available in the catalog along with their data classification. For each combination, it retains only the most recent ingested version (by `table_version`).
___
**platform_creation:** creates and keeps up to date the `prd_mega.sgld48.gld_variable_coverage` table, used by the GLD platform. For every survey with `stacking` = TRUE in the __ingestion_metadata_ table, it reads the survey table and records, one row per country/year/survey/quarter:
- presence (`X`) of each variable listed in `VARIABLE_GROUPS`, plus the derived `informality` and `wage_available` flags;
- the modal `isco_version`, `isic_version`, `icls_v` and `survname`;
- the likely coding depth of `occup_isco`/`occup_isco_2` (4, 3 or 2 digits) and `industrycat_isic` (section, 4, 3 or 2 digits).
> ISCO-08 and ISCO-88 codes are matched against the official ILO unit group codes in `/Volumes/prd_csc_mega/sgld48/vgld48/Workspace/Classification_ISCO/ISCO.xlsx`, combined with a trailing-zero check; other ISCO versions and ISIC codes use the trailing-zero check only. Thresholds, variable groups and helper functions are in `helpers/platform_pipeline.py`.
> Rows are upserted with a MERGE on country/survey_year/survey/quarter. Surveys already in the table with the same `table_version` are skipped, so only new or re-ingested surveys are recomputed. Set `TRUNCATE_BEFORE_RUN` to TRUE in the script to rebuild the table from scratch (e.g. after changing the classification logic).
<br>
<br>


### Publication of individual tables to Microdata Library Job Scripts
___
**json_creation:** creates all the .json files from metadata in the __ingestion_metadata_ table, using country names from the `prd_mega.indicator.country` table and survey metadata from the `survey-metadata.xlsx` file, and saves them in the `json_to_publish` folder. It also computes and verifies github links for those surveys that have documentation published in github.
___
**json_publication:** publishes all the json files in the `json_to_publish` folder, alongside the corresponding datasets (using the file in the `dta_path` column of the __ingestion_metadata_ table), .do files (using the file in the `do_path` column of the __ingestion_metadata_ table), technical documentation/questionnaires (found in the corresponding Docs folder), and any additional data files found in an `Additional Data/` folder alongside the .dta file. AI-generated titles and descriptions are produced for each uploaded resource. 
> Please note that the environment variable "NADA_API_KEY" is used to publish. if the API key needs to be updated, follow [these instructions](https://docs.databricks.com/aws/en/security/secrets/). The scope is GLDKEYVAULT, and it can be managed by anyone in the ITSDA-LKHS-DAP-PROD-gld team.
> Please note that the structure of the Docs folders varies. Some Docs folders contain files, some contain subfolders called Technical and Questionnaires - however these can be empty. For convenience, if documents are correctly organized, they will be published as two separate resources (Questionnaires and Technical Documentation). If they are not, all documents get uploaded as Technical Documentation. 
<br>
<br>


### Publication of harmonized/stacked tables to Microdata Library Job Scripts
___
**harmonized_json_creation:** computes necessary metadata fields and creates the .json files for the _gld_harmonized_*_ tables. 

> Publication to the Microdata Library requires explicit versioning. The **harmonized_json_publication** script assigns a version identifier (V*) to each _gld_harmonized_* table every time it is published. Each published version must include a version statement describing all changes made since the previous publication. This version statement is constructed in **harmonized_json_creation.** For example, consider publishing version V2 of the __gld_harmonized_all_ table. Suppose the current Databricks table version of __gld_harmonized_all_ is 15. To identify the Databricks table version corresponding to the previously published version (V1), the script queries the __ingestion_metadata_ table and retrieves the value of `stacked_all_published_table_version` for rows where `stacked_all_published_version` = 1. In this example, the returned value is 10, indicating that Databricks table version 10 corresponds to the published V1. The script then scans the __ingestion_metadata_ table for all country–year combinations with `stacked_all_published_table_version` > 10 and compiles the version statement accordingly, for example: “Updated data for [Country] [Year], [Country] [Year], …”.
___
**harmonized_json_publication:** forthcoming
<br>
<br>
## Tools
> The `tools` folder contains specific scripts that can aid in the management of the pipeline, but are not part of it. 
<br>
<br>
## Tests
> To run API Integration tests, please set the RUN_API_INTEGRATION flag in the API Integration Tests Config section of the `helpers/config` file to TRUE. 

### Local
#### R tests
Run the full test suite from the repo root:
```bash
Rscript tests/testthat_run.r
```

Run a single test file:
```bash
R -e 'testthat::test_file("tests/testthat/test_do_file_parsing.r")'
```
#### Python tests
Run the full Python test suite from the repo root:
```bash
python -m pytest
```

Run a single test file:
```bash
python -m pytest tests/pytest/test_ingestion_pipeline.py
```
> The Spark-dependent tests in `tests/pytest/test_platform_pipeline.py` are skipped when `pyspark` is not installed.

### Databricks
#### R tests
Import the repository into a Databricks workspace, then run `tests/testthat_run` as a notebook. The notebook uses `%run` commands to execute each test file in sequence.
> Please note that testthat is not able to crawl the testthat folder in Databricks, therefore if a new testing script is created, it needs to be added to the notebook manually to be run in Databricks.

#### Python tests
Import the repository into a Databricks workspace, then run `tests/pytest_run` as a notebook. Please note that this will work only if the repository is added in a `/Workspace/Repos` folder. If the repository is uploaded in a `/Workspace/Users/` folder, the subprocess won't be able to identify pytest scripts. 

## License
This project is licensed under the [MIT License](https://github.com/dime-worldbank/mega-gld/blob/main/LICENSE.txt) together with the [World Bank IGO Rider](https://github.com/dime-worldbank/mega-gld/blob/main/WB-IGO-RIDER.md). The Rider is purely procedural: it reserves all privileges and immunities enjoyed by the World Bank, without adding restrictions to the MIT permissions. Please review both files before using, distributing or contributing.

## Contacts
Should you have any questions or suggestions, please reach out to gld@worldbank.org
