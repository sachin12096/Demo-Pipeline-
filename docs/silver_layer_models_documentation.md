# Silver Layer Models Documentation

## Overview of the Silver Layer

The Silver layer represents a refined and enriched version of the data from the Bronze layer. In this layer, data is cleaned, conformed, and integrated from multiple sources to create a more structured and queryable dataset. The goal of the Silver layer is to provide a "single source of truth" for key business entities.

Key characteristics of the Silver layer include:

* Standardised table names (source_name_table_name - snake_case format)
* Standardised column names (camelCase format)
* Standardised datetime/date format (yyyy-mm-dd hh:mm:ss/yyyy-mm-dd)
* Proper data types ( if a price value is in strings in bronze, it should be a float in the silver)
* Bronze to silver 1-to-1 mapping (for every table in silver, there is a unique table in the bronze)
---

## dbt Models

The Silver layer is built and maintained using dbt. Below is a description of the key dbt models in this layer.

### `ga4_bu_pub_brand_spec_mapping`

*   **Description:** This model creates a mapping table for Google Analytics 4 (GA4) properties, associating them with business units, publication brands, and specialties.
*   **Source:** `bronze.ga4_bu_pub_brand_spec_mapping`
*   **Key Transformations:**
    *   Casts all columns to `VARCHAR(255)`.
    *   Renames columns to camelCase for consistency.

### `ga4_geo_device_metrics`

*   **Description:** This model provides detailed metrics from Google Analytics 4, including user engagement, traffic sources, and geographic/device information.
*   **Source:** `bronze.ga4_geo_device_metrics`
*   **Key Transformations:**
    *   Converts the `date` column to a proper date format.
    *   Casts metric columns to `FLOAT` and dimension columns to `STRING`.
    *   Implements an incremental loading strategy based on the `date` column.

### `gam_bu_publication_brand_speciality_mapping`

*   **Description:** This model maps Google Ad Manager (GAM) ad units to business units, publications, brands, and specialties.
*   **Source:** `bronze.gam_ad_unit_publication_bu_mapping`
*   **Key Transformations:**
    *   Renames columns for clarity (e.g., `Ad_Unit` to `adUnit`).

### `gam_historical_master_silver`

*   **Description:** This model contains historical performance data from Google Ad Manager, including impressions, clicks, and revenue.
*   **Source:** `bronze.gam_historical_master`
*   **Key Transformations:**
    *   Casts date and timestamp columns to their correct data types.
    *   Renames and casts various dimension and metric columns.
    *   Creates a `adUnitTopId` and `adUnitTopName` by coalescing parent and child ad unit fields.
    *   Implements an incremental loading strategy based on the `DATE` column.

### `gam_historical_region_silver`

*   **Description:** This model provides GAM performance metrics aggregated by geographic region (city and country).
*   **Source:** `bronze.gam_historical_region`
*   **Key Transformations:**
    *   Implements an incremental loading strategy based on the `DATE` column.

### `marketo_activities`

*   **Description:** This model captures various marketing activities from Marketo, such as email opens, clicks, and form submissions.
*   **Source:** `bronze.marketo_activities`
*   **Key Transformations:**
    *   Filters for specific activity type IDs.
    *   Converts `activityDate` to a timestamp.
    *   Casts and renames columns to appropriate data types.
    *   Normalizes boolean flags (`isBotActivity`, `isMobileDevice`).
    *   Implements an incremental loading strategy based on `activityDate`.

### `marketo_emails`

*   **Description:** This model contains information about emails sent from Marketo, including their names, subjects, and associated programs.
*   **Source:** `bronze.marketo_emails`
*   **Key Transformations:**
    *   Casts columns to appropriate data types (e.g., `email_id` to `INTEGER`).
    *   Normalizes boolean flags (`email_operational`, `client_branded`, `ab_test`).

### `matomo_site_bu_pub_brand_spec_mapping`

*   **Description:** This model maps Matomo site IDs to business units, publication brands, and specialties.
*   **Source:** `bronze.matomo_site_bu_pub_brand_spec_mapping`
*   **Key Transformations:**
    *   Renames columns for consistency.

### `matomo_visit_details`

*   **Description:** This model provides detailed information about individual user actions within a Matomo visit, such as page views and events.
*   **Source:** `bronze.matomo_VisitDetails`
*   **Key Transformations:**
    *   Casts `ingestionDate` to a `DATE`.
    *   Implements an incremental loading strategy based on `ingestionDate`.

### `matomo_visit_header`

*   **Description:** This model contains header-level information for each user visit tracked by Matomo, including visitor details, device, and location.
*   **Source:** `bronze.matomo_VisitHeader`
*   **Key Transformations:**
    *   Converts `lastActionDateTime` and `serverDatePretty` to timestamp and date types.
    *   Casts various metric and dimension columns to their correct types.
    *   Implements an incremental loading strategy based on `lastActionDateTime`.

### `salesforce_account`

*   **Description:** This model represents the Account object in Salesforce, containing information about customer and partner accounts.
*   **Source:** `bronze.salesforce_account`
*   **Key Transformations:**
    *   Casts columns to their appropriate data types (e.g., `STRING`, `FLOAT`, `BIGINT`).
    *   Normalizes boolean flags.
    *   Converts date and timestamp fields to standard formats.
    *   Renames custom fields (ending in `__c`) to a consistent camelCase format (ending in `C`).
    *   Implements an incremental loading strategy based on `lastModifiedDate`.

### `salesforce_opportunities`

*   **Description:** This model contains a summarized view of Salesforce opportunities, including revenue and product details.
*   **Source:** `bronze.salesforce_opportunities`
*   **Key Transformations:**
    *   Casts `AdjRevenue`, `TotalPrice`, and `CurrencyAdjust` to `FLOAT`.
    *   Converts `IssueDate` and `ExecutionDate` to timestamps.
    *   Implements an incremental loading strategy.

### `salesforce_opportunity`

*   **Description:** This model represents the Opportunity object in Salesforce, tracking potential revenue-generating events.
*   **Source:** `bronze.salesforce_opportunity`
*   **Key Transformations:**
    *   Similar to `salesforce_account`, it casts fields, normalizes booleans, converts dates, and renames custom fields.
    *   Implements an incremental loading strategy based on `lastModifiedDate`.

### `salesforce_opportunity_line_item`

*   **Description:** This model represents the Opportunity Product (OpportunityLineItem) object in Salesforce, which links products to opportunities.
*   **Source:** `bronze.salesforce_opportunity_line_item`
*   **Key Transformations:**
    *   Casts fields, normalizes booleans, converts dates, and renames custom fields.
    *   Implements an incremental loading strategy based on `lastModifiedDate`.

### `salesforce_product`

*   **Description:** This model represents the Product2 object in Salesforce, containing information about the products and services that are sold.
*   **Source:** `bronze.salesforce_product`
*   **Key Transformations:**
    *   Casts fields, normalizes booleans, converts dates, and renames custom fields.
    *   Implements an incremental loading strategy based on `lastModifiedDate`.

### `salesforce_record_type`

*   **Description:** This model contains information about Record Types in Salesforce, which are used to offer different business processes, picklist values, and page layouts to different users.
*   **Source:** `bronze.salesforce_record_type`
*   **Key Transformations:**
    *   Casts fields and normalizes booleans.
    *   Implements an incremental loading strategy based on `lastModifiedDate`.

### `salesforce_user`

*   **Description:** This model represents the User object in Salesforce, containing information about users of the system.
*   **Source:** `bronze.salesforce_user`
*   **Key Transformations:**
    *   Casts fields, normalizes booleans, and converts dates.
    *   Implements an incremental loading strategy based on `lastModifiedDate`.