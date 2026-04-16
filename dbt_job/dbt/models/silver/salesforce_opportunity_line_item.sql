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
    CAST(OpportunityId AS STRING) AS opportunityId,
    {{ to_bigint('SortOrder') }} AS sortOrder,

    CAST(PricebookEntryId AS STRING) AS pricebookEntryId,
    CAST(Product2Id AS STRING) AS product2Id,
    CAST(ProductCode AS STRING) AS productCode,
    CAST(Name AS STRING) AS name,
    CAST(CurrencyIsoCode AS STRING) AS currencyIsoCode,

    {{ to_float('Quantity') }} AS quantity,
    {{ to_float('Discount') }} AS discount,
    {{ to_float('Subtotal') }} AS subtotal,
    {{ to_float('TotalPrice') }} AS totalPrice,
    {{ to_float('UnitPrice') }} AS unitPrice,
    {{ to_float('ListPrice') }} AS listPrice,

    {{ convert_yyyymmddhhmmss('ServiceDate') }} AS serviceDate,
    CAST(Description AS STRING) AS description,

    {{ convert_yyyymmddhhmmss('CreatedDate') }} AS createdDate,
    CAST(CreatedById AS STRING) AS createdById,

    {{ convert_yyyymmddhhmmss('LastModifiedDate') }} AS lastModifiedDate,
    CAST(LastModifiedById AS STRING) AS lastModifiedById,

    {{ convert_yyyymmddhhmmss('SystemModstamp') }} AS systemModstamp,

    CASE
        WHEN LOWER(CAST(IsDeleted AS STRING)) IN ('true','t','1') THEN TRUE
        WHEN LOWER(CAST(IsDeleted AS STRING)) IN ('false','f','0') THEN FALSE
        ELSE NULL
    END AS isDeleted,

    {{ convert_yyyymmddhhmmss('LastViewedDate') }} AS lastViewedDate,
    {{ convert_yyyymmddhhmmss('LastReferencedDate') }} AS lastReferencedDate,

    CAST(Page_Type__c AS STRING) AS pageTypeC,
    {{ to_float('Page_count_for_production__c') }} AS pageCountForProductionC,
    {{ to_float('Page_count_for_frequency__c') }} AS pageCountForFrequencyC,
    {{ to_float('Copy_of_page_count_for_frequency__c') }} AS copyOfPageCountForFrequencyC,
    {{ to_float('Copy_of_Page_count_for_production__c') }} AS copyOfPageCountForProductionC,
    CAST(Copy_of_Product_Code__c AS STRING) AS copyOfProductCodeC,
    CAST(Format__c AS STRING) AS formatC,
    CAST(Revenue_Center_for_Allocation__c AS STRING) AS revenueCenterForAllocationC,

    {{ convert_yyyymmddhhmmss('Billing_Date__c') }} AS billingDateC,
    {{ convert_yyyymmddhhmmss('Issue_Date__c') }} AS issueDateC,

    CAST(JCO_Class__c AS STRING) AS jcoClassC,
    {{ to_float('Revenue_Earned__c') }} AS revenueEarnedC,
    CAST(Opportunity_Product_Number__c AS STRING) AS opportunityProductNumberC,
    CAST(Notes__c AS STRING) AS notesC,
    CAST(Campaign__c AS STRING) AS campaignC,

    CASE WHEN LOWER(CAST(Completed__c AS STRING)) IN ('true','t','1') THEN TRUE
         WHEN LOWER(CAST(Completed__c AS STRING)) IN ('false','f','0') THEN FALSE
         ELSE NULL END AS completedC,

    CAST(Opp_Product_Account__c AS STRING) AS oppProductAccountC,

    CASE WHEN LOWER(CAST(Is_Opp_Closed_Won__c AS STRING)) IN ('true','t','1') THEN TRUE
         WHEN LOWER(CAST(Is_Opp_Closed_Won__c AS STRING)) IN ('false','f','0') THEN FALSE
         ELSE NULL END AS isOppClosedWonC,

    CAST(Opp_Product_Rev_Ctr__c AS STRING) AS oppProductRevCtrC,
    CAST(Opp_Product_Opp_Number__c AS STRING) AS oppProductOppNumberC,
    CAST(Opp_Product_Owner_Alias__c AS STRING) AS oppProductOwnerAliasC,
    CAST(Opp_Product_Product_Category__c AS STRING) AS oppProductProductCategoryC,
    CAST(Opp_Product_Product_Name__c AS STRING) AS oppProductProductNameC,
    CAST(Record_Type_Text__c AS STRING) AS recordTypeTextC,

    {{ to_float('Billable_Amount__c') }} AS billableAmountC,
    CAST(Issue_Date_Month__c AS STRING) AS issueDateMonthC,
    CAST(Ad_Type__c AS STRING) AS adTypeC,
    CAST(Ad_Unit__c AS STRING) AS adUnitC,
    {{ to_float('Impressions__c') }} AS impressionsC,
    {{ to_float('Number_of_Pages__c') }} AS numberOfPagesC,
    CAST(Manufacturer_Ad_Code__c AS STRING) AS manufacturerAdCodeC,
    CAST(Product_Format__c AS STRING) AS productFormatC,
    CAST(Targeting_Parameters__c AS STRING) AS targetingParametersC,
    CAST(Conga_Product_Details__c AS STRING) AS congaProductDetailsC,
    CAST(Print_Position__c AS STRING) AS printPositionC,
    CAST(Product_Option_ID__c AS STRING) AS productOptionIdC,

    CASE WHEN LOWER(CAST(Is_Bundle_Product__c AS STRING)) IN ('true','t','1') THEN TRUE
         WHEN LOWER(CAST(Is_Bundle_Product__c AS STRING)) IN ('false','f','0') THEN FALSE
         ELSE NULL END AS isBundleProductC,

    CAST(Product_Family__c AS STRING) AS productFamilyC,
    {{ to_float('Bundle_Price__c') }} AS bundlePriceC,
    CAST(Bundle_Product_Name__c AS STRING) AS bundleProductNameC,

    CASE WHEN LOWER(CAST(Opp_Closed_V2__c AS STRING)) IN ('true','t','1') THEN TRUE
         WHEN LOWER(CAST(Opp_Closed_V2__c AS STRING)) IN ('false','f','0') THEN FALSE
         ELSE NULL END AS oppClosedV2C,

    {{ to_float('Line_Number__c') }} AS lineNumberC,

    CASE WHEN LOWER(CAST(Is_Issue_Date_In_This_Year__c AS STRING)) IN ('true','t','1') THEN TRUE
         WHEN LOWER(CAST(Is_Issue_Date_In_This_Year__c AS STRING)) IN ('false','f','0') THEN FALSE
         ELSE NULL END AS isIssueDateInThisYearC,

    CAST(Opportunity_Owner_ID__c AS STRING) AS opportunityOwnerIdC,
    CASE WHEN LOWER(CAST(Include_in_Annual_Revenue_this_CY__c AS STRING)) IN ('true','t','1') THEN TRUE
         WHEN LOWER(CAST(Include_in_Annual_Revenue_this_CY__c AS STRING)) IN ('false','f','0') THEN FALSE
         ELSE NULL END AS includeInAnnualRevenueThisCyC,

    CAST(Opportunity_ID__c AS STRING) AS opportunityIdC,
    CAST(Opp_Owner_Lookup__c AS STRING) AS oppOwnerLookupC,
    CAST(Single_Use_Field_for_Bulk_Updates__c AS STRING) AS singleUseFieldForBulkUpdatesC,
    CAST(Invoice__c AS STRING) AS invoiceC,
    CAST(Ad_Status__c AS STRING) AS adStatusC,
    CAST(Ad_Status_Print__c AS STRING) AS adStatusPrintC,

    {{ to_float('Bundle_Gross_Amount__c') }} AS bundleGrossAmountC,
    {{ to_float('Bundle_Discount_Amount__c') }} AS bundleDiscountAmountC,

    {{ convert_yyyymmddhhmmss('Materials_Due_Date__c') }} AS materialsDueDateC,
    {{ to_float('Discount_Amount__c') }} AS discountAmountC,
    {{ convert_yyyymmddhhmmss('Issue_End_Date__c') }} AS issueEndDateC,
    {{ to_float('Total_List_Price__c') }} AS totalListPriceC,
    CAST(HCP_Level_Data__c AS STRING) AS hcpLevelDataC,
    {{ convert_yyyymmddhhmmss('Start_Date__c') }} AS startDateC,
    CAST(Production_Notes__c AS STRING) AS productionNotesC,
    {{ convert_yyyymmddhhmmss('Revenue_Earned_Date__c') }} AS revenueEarnedDateC,

    CAST(Premium_Position__c AS STRING) AS premiumPositionC,

    CASE WHEN LOWER(CAST(Paid__c AS STRING)) IN ('true','t','1') THEN TRUE
         WHEN LOWER(CAST(Paid__c AS STRING)) IN ('false','f','0') THEN FALSE
         ELSE NULL END AS paidC,

    CAST(Indirect_Sales_Rep__c AS STRING) AS indirectSalesRepC,
    {{ to_float('First_Year_Revenue__c') }} AS firstYearRevenueC,
    {{ to_float('Commission_Paid__c') }} AS commissionPaidC,
    CAST(Commission_Category__c AS STRING) AS commissionCategoryC,
    CAST(Commission_Category_Reference__c AS STRING) AS commissionCategoryReferenceC,
    Opportunity_Product_Sales_Channel__c AS opportunityProductSalesChannelC
    FROM {{ source('bronze', 'salesforce_opportunity_line_item') }}
)

SELECT * FROM source_data

{% if is_incremental() %}
      WHERE lastModifiedDate >= (SELECT MAX(lastModifiedDate) FROM {{ this }})
{% endif %}
