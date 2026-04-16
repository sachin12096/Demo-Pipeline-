{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    id='id'
  )
}}

WITH source_data AS (

    SELECT
        CAST(Id AS STRING) AS id,
        CAST(Name AS STRING) AS name,
        CAST(ProductCode AS STRING) AS productCode,
        CAST(Description AS STRING) AS description,
        CAST(Family AS STRING) AS family,
        CAST(CurrencyIsoCode AS STRING) AS currencyIsoCode,
        CAST(ExternalDataSourceId AS STRING) AS externalDataSourceId,
        CAST(ExternalId AS STRING) AS externalId,
        CAST(DisplayUrl AS STRING) AS displayUrl,
        CAST(QuantityUnitOfMeasure AS STRING) AS quantityUnitOfMeasure,
        CAST(StockKeepingUnit AS STRING) AS stockKeepingUnit,

        CASE
            WHEN LOWER(CAST(IsActive AS STRING)) IN ('true','t','1') THEN TRUE
            WHEN LOWER(CAST(IsActive AS STRING)) IN ('false','f','0') THEN FALSE
            ELSE NULL
        END AS isActive,

        CASE
            WHEN LOWER(CAST(IsDeleted AS STRING)) IN ('true','t','1') THEN TRUE
            WHEN LOWER(CAST(IsDeleted AS STRING)) IN ('false','f','0') THEN FALSE
            ELSE NULL
        END AS isDeleted,

        CASE
            WHEN LOWER(CAST(IsArchived AS STRING)) IN ('true','t','1') THEN TRUE
            WHEN LOWER(CAST(IsArchived AS STRING)) IN ('false','f','0') THEN FALSE
            ELSE NULL
        END AS isArchived,

        {{ convert_yyyymmddhhmmss('CreatedDate') }} AS createdDate,
        CAST(CreatedById AS STRING) AS createdById,
        {{ convert_yyyymmddhhmmss('LastModifiedDate') }} AS lastModifiedDate,
        CAST(LastModifiedById AS STRING) AS lastModifiedById,
        {{ convert_yyyymmddhhmmss('SystemModstamp') }} AS systemModstamp,
        {{ convert_yyyymmddhhmmss('LastViewedDate') }} AS lastViewedDate,
        {{ convert_yyyymmddhhmmss('LastReferencedDate') }} AS lastReferencedDate,

        CAST(Product2Id__c AS STRING) AS product2IdC,
        CAST(Product_Id__c AS STRING) AS productIdC,
        CAST(Sub_Product__c AS STRING) AS subProductC,
        CAST(Product_Category__c AS STRING) AS productCategoryC,
        CAST(Revenue_Center__c AS STRING) AS revenueCenterC,
        CAST(Revenue_Center_for_Allocation__c AS STRING) AS revenueCenterForAllocationC,
        CAST(Revenue_Recognition__c AS STRING) AS revenueRecognitionC,
        CAST(Business_Unit__c AS STRING) AS businessUnitC,
        CAST(Format__c AS STRING) AS formatC,
        CAST(Publication__c AS STRING) AS publicationC,
        CAST(Frequency__c AS STRING) AS frequencyC,
        CAST(Product_Code_Search__c AS STRING) AS productCodeSearchC,
        CAST(Page_Type__c AS STRING) AS pageTypeC,
        CAST(Position_Charge__c AS STRING) AS positionChargeC,
        CAST(Advertisement_Size__c AS STRING) AS advertisementSizeC,
        CAST(Production_Page_Count__c AS STRING) AS productionPageCountCRaw,
        CAST(Frequency_page_count__c AS STRING) AS frequencyPageCountCRaw,
        CAST(cpqma_ExternalId__c AS STRING) AS cpqmaExternalIdC,
        CAST(Commission_Category__c AS STRING) AS commissionCategoryC,
        CAST(Commission_Category_flow__c AS STRING) AS commissionCategoryFlowC,
        CAST(Single_Use_Product_Field__c AS STRING) AS singleUseProductFieldC,
        CAST(APN_Product_2__c AS STRING) AS apnProduct2C,
        CAST(JCO_CLASS__c AS STRING) AS jcoClassC,
        CAST(prod__c AS STRING) AS prodC,
        {{ to_bigint('Production_Page_Count__c') }} AS productionPageCountC,
        {{ to_bigint('Frequency_page_count__c') }} AS frequencyPageCountC,
        CAST(ExternalId AS STRING) AS externalId_duplicate,
        CAST(DisplayUrl AS STRING) AS displayUrl_duplicate

    FROM {{ source('bronze', 'salesforce_product') }}
)

SELECT * FROM source_data

{% if is_incremental() %}
      WHERE lastModifiedDate >= (SELECT MAX(lastModifiedDate) FROM {{ this }})
{% endif %}