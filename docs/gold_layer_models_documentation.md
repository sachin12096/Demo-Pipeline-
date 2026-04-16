# Gold Layer Models Documentation

## Overview of the Gold Layer

The Gold layer is the most refined layer in the data platform, designed for business intelligence (BI) and reporting. Gold layer tables are often aggregated and optimized for specific use cases, providing the data needed to power dashboards and answer key business questions.

Key characteristics of the Gold layer include:

* Joins and Aggregates with mapping tables
* Each gold table caters to a report in a Dashboard

---

## dbt Models

The Gold layer is built and maintained using dbt. Below is a description of the key dbt models in this layer.

### `ad_inventory_summary`

*   **Description:** This model provides a summary of ad inventory, including sold and unsold impressions, and calculates the sell-through rate. It is used for analyzing ad sales and inventory utilization.
*   **Sources:**
    *   `silver.gam_historical_master_silver`
    *   `silver.salesforce_gam_mapping`
    *   `silver.salesforce_opportunity_line_item`
    *   `silver.gam_bu_publication_brand_speciality_mapping`
*   **Business Logic:**
    *   Classifies impressions as "sold" or "unsold" based on the `lineItemType` from GAM.
    *   Joins GAM data with Salesforce data to enrich with product and advertiser details.
    *   Calculates `sellThruRate` as `soldImps / (soldImps + unsoldImps)`.
    *   Normalizes product types based on keywords in the product name.

### `ga4_analytics_gold`

*   **Description:** This model enriches the GA4 metrics with specialty information from the mapping table, preparing it for use in dashboards.
*   **Sources:**
    *   `silver.ga4_geo_device_metrics`
    *   `silver.ga4_bu_pub_brand_spec_mapping`
*   **Business Logic:**
    *   Joins the base GA4 metrics with the business unit and publication mapping to add the `specialty` dimension.

### `ga4_top_content`

*   **Description:** This model identifies the top 10 performing content based on page views from Google Analytics 4.
*   **Sources:**
    *   `silver.ga4_geo_device_metrics`
    *   `silver.ga4_bu_pub_brand_spec_mapping`
*   **Business Logic:**
    *   Aggregates `screenPageViews` and `averageSessionDuration` by various dimensions including `pageTitle` and `fullPageUrl`.
    *   Ranks the content based on `totalPageViews` and filters for the top 10.

### `gam_historical_master_gold`

*   **Description:** This model enriches the GAM historical data with business unit, publication, and specialty information.
*   **Sources:**
    *   `silver.gam_historical_master_silver`
    *   `silver.gam_bu_publication_brand_speciality_mapping`
*   **Business Logic:**
    *   Joins the GAM historical data with the GAM mapping table on `adUnitTopName` to add business context.

### `gam_region_metrics`

*   **Description:** This model provides a clean, aggregated view of GAM performance metrics by geographic region.
*   **Source:** `silver.gam_historical_region_silver`
*   **Business Logic:**
    *   This model is primarily a pass-through from the silver layer, intended for reporting on regional ad performance.

### `marketo_performance_metrics`

*   **Description:** This model aggregates Marketo email performance metrics, including sends, deliveries, opens, clicks, and bounces, and joins them with Salesforce revenue data.
*   **Sources:**
    *   `silver.marketo_emails`
    *   `silver.marketo_activities`
    *   `silver.salesforce_opportunity`
    *   `silver.salesforce_opportunity_line_item`
    *   `silver.salesforce_account`
    *   `silver.marketo_salesforce_mapping`
*   **Business Logic:**
    *   Aggregates activities by email to calculate performance counts.
    *   Joins with Salesforce data via a mapping table to associate email campaigns with revenue.
    *   Provides a comprehensive view of Marketo email campaign performance and its impact on revenue.

### `marketo_top_content`

*   **Description:** This model identifies the top-performing links in Marketo emails based on clicks.
*   **Sources:**
    *   `silver.marketo_emails`
    *   `silver.marketo_activities`
*   **Business Logic:**
    *   Filters for "Click Email" activities.
    *   Aggregates clicks by link to identify the most clicked-on content.

### `matomo_dashboard_metrics`

*   **Description:** This model calculates video engagement metrics from Matomo data, such as total plays, completions, and view duration.
*   **Sources:**
    *   `silver.matomo_visit_header`
    *   `silver.matomo_visit_details`
    *   `silver.matomo_site_bu_pub_brand_spec_mapping`
*   **Business Logic:**
    *   Uses a custom macro `get_matomo_mapping_rules()` to resolve publication, business unit, and specialty from the URL.
    *   Identifies video sessions and calculates metrics like `watchedTime`, `mediaLength`, and `videoCompleted`.
    *   Aggregates these metrics to provide a summary of video engagement.