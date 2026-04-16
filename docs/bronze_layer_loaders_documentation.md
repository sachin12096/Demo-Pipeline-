
# Bronze Layer Loaders Documentation

## Overview of the Bronze Layer

The Bronze layer is the first stop for raw data ingested into our data platform. It's designed to be a direct copy of source system data, with minimal to no transformations. The primary goal of the Bronze layer is to provide a historical archive of all data in its original, untransformed state. This allows us to replay data pipelines from the beginning if needed and ensures we have a complete audit trail.

Key characteristics of the Bronze layer include:

*   **Raw Data:** Data is ingested as-is from the source systems.
*   **Schema on Read:** We don't enforce a strict schema on write. Instead, schema is applied when the data is read, allowing for flexibility as source systems evolve.
*   **Upsert-Only:** Data is typically not just appended, but upserted.
*   **Minimal Transformations:** The only transformations applied are those necessary for basic storage and partitioning (e.g., converting to a standard file format like Delta Lake).

---

## CSVLoader

The `CSVLoader` is a generic, configurable loader for ingesting CSV files from a local directory into Delta Lake.

### How it Works

*   **Source System and Input Format:**
    *   Source: Local filesystem directory containing one or more CSV files.
    *   Input Format: CSV files.

*   **Transformation Logic:**
    *   The loader can be configured to handle CSVs with or without a header row.
    *   It supports both schema inference and explicitly defined schemas via a JSON configuration.
    *   If a schema is provided, the loader will attempt to cast the string values from the CSV to the specified data types (`string`, `int`, `double`, `boolean`, `timestamp`, `date`).
    *   It includes logic to handle various date and timestamp formats, including Excel serial numbers.
    *   Empty string values are normalized to `null`.

*   **Load Destination:**
    *   Destination: A Delta Lake table specified in the configuration.
    *   The loader performs a `merge` operation into the target table based on a defined set of merge keys.

*   **Scheduling or Orchestration:**
    *   The `CSVLoader` is designed to be run as a script or as part of a larger orchestration workflow. It processes all CSV files present in the configured source directory at the time of execution.

*   **Error Handling and Retries:**
    *   The loader will log an error and skip any file that fails during processing, allowing the job to continue with other files.
    *   It logs warnings for rows with column count mismatches.

*   **Data Validation and Logging:**
    *   Logs the start and end of each job and file processing.
    *   Logs the number of successful and failed files, and the total number of rows processed.
    *   If no schema is provided, it defaults to an all-string schema.

*   **Dependencies:**
    *   PySpark
    *   `insights_core.utils.spark_builder`
    *   `insights_core.deltalake.delta_lake`

*   **Notes / Caveats:**
    *   The loader processes files in batches to handle large CSVs without running out of memory. The batch size is configurable.
    *   The configuration for the loader is driven by a JSON file (`temp.json` by default, but can be overridden).

---

## GA4Loader

The `GA4Loader` extracts data from the Google Analytics 4 (GA4) Data API and loads it into Delta Lake.

### How it Works

*   **Source System and Input Format:**
    *   Source: Google Analytics 4 Data API.
    *   Input Format: JSON data from the API.

*   **Transformation Logic:**
    *   The loader fetches data based on a configuration file that specifies the GA4 accounts, properties, and metrics to extract.
    *   It enriches the raw GA4 data with metadata from the configuration, such as `business_unit`, `publication`, and `account_name`.
    *   It filters data based on URL patterns defined in the configuration to associate page views with the correct publication.

*   **Load Destination:**
    *   Destination: Three separate Delta Lake tables:
        *   `ga4_base_metrics`
        *   `ga4_traffic_sources_metrics`
        *   `ga4_geo_device_metrics`
    *   The loader performs a `merge` operation into the target tables.

*   **Scheduling or Orchestration:**
    *   The loader is designed to be run with a specified `start_date` and `end_date`. It can be scheduled to run daily to pull the previous day's data.

*   **Error Handling and Retries:**
    *   The loader includes basic error logging but does not have a built-in retry mechanism for API failures. The underlying Google API client library may handle some retries.

*   **Data Validation and Logging:**
    *   Logs the start and end of the extraction process.
    *   Logs the number of accounts and properties being processed.
    *   Logs the batch size and the date range of the extraction.

*   **Dependencies:**
    *   PySpark
    *   Pandas
    *   PyYAML
    *   Google Analytics Data API Client Library
    *   `insights_core.utils.spark_builder`
    *   `insights_core.deltalake.delta_lake`

*   **Notes / Caveats:**
    *   Authentication is handled via OAuth 2.0 credentials (client ID, client secret, and refresh token).
    *   The loader processes data in two levels of batching: an API batch size for fetching from the GA4 API and a larger batch size for writing to Delta Lake. This is to manage memory and API quotas.

---

## GAMAdUnitMappingLoader

The `GamAdUnitMappingLoader` is a simple loader for ingesting a CSV file that maps GAM Ad Units to publications and business units.

### How it Works

*   **Source System and Input Format:**
    *   Source: A CSV file from a specified path.
    *   Input Format: CSV.

*   **Transformation Logic:**
    *   It sanitizes column names by removing non-alphanumeric characters and replacing spaces with underscores to make them compatible with Delta Lake.

*   **Load Destination:**
    *   Destination: A Delta Lake table named `gam_ad_unit_publication_bu_mapping`.
    *   The loader performs a `merge` operation.

*   **Scheduling or Orchestration:**
    *   This loader is likely run on an ad-hoc basis whenever the mapping file is updated.

*   **Error Handling and Retries:**
    *   No specific error handling beyond what PySpark provides.

*   **Data Validation and Logging:**
    *   Logs when the process starts and when data is loaded.

*   **Dependencies:**
    *   PySpark
    *   `insights_core.utils.spark_builder`
    *   `insights_core.deltalake.delta_lake`

*   **Notes / Caveats:**
    *   This is a straightforward CSV-to-Delta loader with minimal logic.

---

## GAMReportLoader

The `GAMReportLoader` extracts reports from Google Ad Manager (GAM) and loads them into Delta Lake.

### How it Works

*   **Source System and Input Format:**
    *   Source: Google Ad Manager API.
    *   Input Format: The loader requests reports in `CSV_DUMP` format.

*   **Transformation Logic:**
    *   It can generate three types of reports: `historical`, `reach`, and `historical_region`.
    *   The dimensions and columns for these reports are defined in a YAML configuration file.
    *   It sanitizes column names from the report to make them Delta Lake-friendly.
    *   It adds a `date_data` column for partitioning.

*   **Load Destination:**
    *   Destination: Three separate Delta Lake tables:
        *   `gam_historical_master`
        *   `gam_reach`
        *   `gam_historical_region`
    *   The loader performs a `merge` operation.

*   **Scheduling or Orchestration:**
    *   The loader can be run for a specific date range. It's intended to be scheduled to run daily.

*   **Error Handling and Retries:**
    *   The GAM API client handles waiting for the report to be generated. The loader itself does not have a retry mechanism for failed report downloads.

*   **Data Validation and Logging:**
    *   Logs the start and end of the ETL process.
    *   Logs the date range and report type being run.
    *   Logs the download of each report and its upload to the lakehouse.

*   **Dependencies:**
    *   PySpark
    *   PyYAML
    *   Google Ad Manager API Client Library
    *   `insights_core.utils.spark_builder`
    *   `insights_core.deltalake.delta_lake`

*   **Notes / Caveats:**
    *   Authentication is via a YAML configuration containing the application name, network code, and OAuth 2.0 credentials.
    *   The loader first downloads the report to a local directory, then uploads it to the lakehouse, and finally processes it with Spark. The local and lakehouse copies are cleaned up after processing.

---

## MatomoSiteMappingLoader

This loader ingests a CSV file that maps Matomo Site IDs to publications, brands, and specialties.

### How it Works

*   **Source System and Input Format:**
    *   Source: A CSV file from a specified path.
    *   Input Format: CSV.

*   **Transformation Logic:**
    *   Sanitizes column names.
    *   It performs a forward-fill (`ffill`) on the `ID`, `Matomo Measurable Name`, and `BU` columns to handle sparse data in the source CSV.
    *   It removes rows with no `ID`.

*   **Load Destination:**
    *   Destination: A Delta Lake table named `matomo_site_publication_brand_speciality_mapping`.
    *   The loader performs a `merge` operation.

*   **Scheduling or Orchestration:**
    *   Likely run on an ad-hoc basis when the mapping file is updated.

*   **Error Handling and Retries:**
    *   No specific error handling beyond what PySpark provides.

*   **Data Validation and Logging:**
    *   Logs the start and end of the process and the number of rows and columns loaded.

*   **Dependencies:**
    *   PySpark
    *   `insights_core.utils.spark_builder`
    *   `insights_core.deltalake.delta_lake`

*   **Notes / Caveats:**
    *   The forward-fill logic is a key feature of this loader, designed to handle the specific format of the Matomo mapping file.

---

## NSLoader (NetSuite Loader)

The `NSLoader` extracts data from NetSuite's SuiteQL API and loads it into Delta Lake.

### How it Works

*   **Source System and Input Format:**
    *   Source: NetSuite SuiteQL API.
    *   Input Format: JSON data from the API.

*   **Transformation Logic:**
    *   The loader is driven by a JSON configuration file that defines a list of "jobs." Each job specifies a source table, target table, merge keys, and an optional incremental date key.
    *   It can either run a `SELECT *` query on the source table or execute a custom SOQL query from the configuration.
    *   It filters data based on a date range using the `incremental_date_key`.
    *   All fields are converted to strings to handle schema variations. Complex types (dicts, lists) are JSON-encoded.

*   **Load Destination:**
    *   Destination: A Delta Lake table specified in the job configuration.
    *   The loader performs a `merge` operation.

*   **Scheduling or Orchestration:**
    *   Designed to be run with a `start_date` and `end_date`, making it suitable for daily scheduled runs.

*   **Error Handling and Retries:**
    *   If a job fails, it logs the exception and continues to the next job.

*   **Data Validation and Logging:**
    *   Logs the start and end of each job and the total number of rows processed.

*   **Dependencies:**
    *   PySpark
    *   requests
    *   requests_oauthlib
    *   `insights_core.utils.spark_builder`
    *   `insights_core.deltalake.delta_lake`

*   **Notes / Caveats:**
    *   Authentication is via OAuth 1.0.
    *   The loader paginates through the API results to handle large datasets.

---

## SalesforceLoader

The `SalesforceLoader` extracts data from Salesforce using SOQL queries and loads it into Delta Lake.

### How it Works

*   **Source System and Input Format:**
    *   Source: Salesforce REST API (SOQL).
    *   Input Format: JSON data from the API.

*   **Transformation Logic:**
    *   Similar to `NSLoader`, it's configured via a JSON file that defines jobs.
    *   If a `query` is not provided in the job config, it will automatically generate a `SELECT *` query by first describing the sObject to get all field names.
    *   It supports incremental loads using a date filter on a specified `incremental_date_key`.
    *   All fields are converted to strings. Nested structures are JSON-encoded.

*   **Load Destination:**
    *   Destination: A Delta Lake table specified in the job configuration.
    *   The loader performs a `merge` operation.

*   **Scheduling or Orchestration:**
    *   Designed to be run with a `start_date` and `end_date`.

*   **Error Handling and Retries:**
    *   Includes a mechanism to automatically refresh the OAuth 2.0 access token if it expires (on a 401 response) and retry the request once.
    *   If a job fails, it logs the exception and continues to the next job.

*   **Data Validation and Logging:**
    *   Logs the start and end of each job and the total rows processed.
    *   Logs token refresh attempts.

*   **Dependencies:**
    *   PySpark
    *   requests
    *   `insights_core.utils.spark_builder`
    *   `insights_core.deltalake.delta_lake`

*   **Notes / Caveats:**
    *   Authentication is via OAuth 2.0 with a refresh token.
    *   The loader handles API pagination by following the `nextRecordsUrl` provided by the Salesforce API.

---

## SF_GAM_MappingGenerator

This is a utility script to generate a *random* mapping between Salesforce Line Item IDs and GAM Line Item IDs.

### How it Works

*   **Source System and Input Format:**
    *   Source: Two CSV files, one containing Salesforce Line Item IDs and the other containing GAM Line Item IDs.
    *   Input Format: CSV.

*   **Transformation Logic:**
    *   For each Salesforce ID, it randomly assigns between `min_links` and `max_links` GAM IDs.
    *   It adds an `ingestion_date` column to the final DataFrame.

*   **Load Destination:**
    *   Destination: A Delta Lake table named `sf_gam_line_item_mapping`.
    *   The loader performs a `merge` operation.

*   **Scheduling or Orchestration:**
    *   This is intended for ad-hoc or development use to create test data. It should not be used in a production data pipeline.

*   **Error Handling and Retries:**
    *   None.

*   **Data Validation and Logging:**
    *   Logs the number of IDs loaded from each CSV and the number of mappings generated.

*   **Dependencies:**
    *   PySpark
    *   `insights_core.utils.spark_builder`
    *   `insights_core.deltalake.delta_lake`

*   **Notes / Caveats:**
    *   **This loader generates random, non-deterministic data.** It is not suitable for production use.

---

## SFTPLoader

The `SFTPLoader` is a robust, configurable loader for ingesting files from an SFTP server into Delta Lake.

### How it Works

*   **Source System and Input Format:**
    *   Source: An SFTP server.
    *   Input Format: CSV files.

*   **Transformation Logic:**
    *   The loader is driven by a JSON configuration file that defines jobs. Each job specifies a source directory, file naming patterns (`name_prefix`, `name_suffix`, `date_format`), and target table.
    *   It discovers files in the source directory that match the naming pattern and fall within the specified date range.
    *   It supports explicit schemas, schema inference, or defaulting to an all-string schema.
    *   It can flatten a nested JSON string from one column into multiple top-level columns.
    *   It includes a deduplication feature to handle records with the same merge key, preferring records with a non-null value in a specified `dedup_key` column.

*   **Load Destination:**
    *   Destination: A Delta Lake table specified in the job configuration.
    *   The loader performs a `merge` operation.

*   **Scheduling or Orchestration:**
    *   Designed to be run with a `start_date` and `end_date`. After processing a file, it moves it to a `processed_dir` on the SFTP server to prevent reprocessing.

*   **Error Handling and Retries:**
    *   Includes an exponential backoff with jitter retry mechanism for downloading files from the SFTP server.
    *   If a file fails to process after being downloaded, it logs the error and continues to the next file.

*   **Data Validation and Logging:**
    *   Logs file discovery, download attempts, and processing status.
    *   Logs batch processing progress.

*   **Dependencies:**
    *   PySpark
    *   `insights_core.sftp.sftp_client`
    *   `insights_core.utils.spark_builder`
    *   `insights_core.deltalake.delta_lake`

*   **Notes / Caveats:**
    *   The loader downloads files from SFTP to a temporary local directory before processing them with Spark.
    *   The file discovery logic can parse dates from filenames in various formats (`dd-mm-yyyy`, `mm-dd-yyyy`, `MMMMyyyy-MMMMyyyy`).
