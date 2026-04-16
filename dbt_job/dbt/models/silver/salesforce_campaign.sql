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
        CASE WHEN LOWER(TRIM(CAST(IsDeleted AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(IsDeleted AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isDeleted,
        CAST(Name AS STRING) AS name,
        CAST(ParentId AS STRING) AS parentId,
        CAST(Type AS STRING) AS type,
        CAST(Status AS STRING) AS status,
        {{ convert_yyyymmddhhmmss('StartDate') }} AS startDate,
        {{ convert_yyyymmddhhmmss('EndDate') }} AS endDate,
        CAST(CurrencyIsoCode AS STRING) AS currencyIsoCode,
        {{ to_float('ExpectedRevenue') }} AS expectedRevenue,
        {{ to_float('BudgetedCost') }} AS budgetedCost,
        {{ to_float('ActualCost') }} AS actualCost,
        CAST(ExpectedResponse AS STRING) AS expectedResponse,
        {{ to_float('NumberSent') }} AS numberSent,
        CASE WHEN LOWER(TRIM(CAST(IsActive AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(IsActive AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS isActive,
        CAST(Description AS STRING) AS description,
        CAST(CampaignImageId AS STRING) AS campaignImageId,
        CAST(TenantId AS STRING) AS tenantId,
        {{ to_float('NumberOfLeads') }} AS numberOfLeads,
        {{ to_float('NumberOfConvertedLeads') }} AS numberOfConvertedLeads,
        {{ to_float('NumberOfContacts') }} AS numberOfContacts,
        {{ to_float('NumberOfResponses') }} AS numberOfResponses,
        {{ to_float('NumberOfOpportunities') }} AS numberOfOpportunities,
        {{ to_float('NumberOfWonOpportunities') }} AS numberOfWonOpportunities,
        {{ to_float('AmountAllOpportunities') }} AS amountAllOpportunities,
        {{ to_float('AmountWonOpportunities') }} AS amountWonOpportunities,
        {{ to_float('HierarchyNumberOfLeads') }} AS hierarchyNumberOfLeads,
        {{ to_float('HierarchyNumberOfConvertedLeads') }} AS hierarchyNumberOfConvertedLeads,
        {{ to_float('HierarchyNumberOfContacts') }} AS hierarchyNumberOfContacts,
        {{ to_float('HierarchyNumberOfResponses') }} AS hierarchyNumberOfResponses,
        {{ to_float('HierarchyNumberOfOpportunities') }} AS hierarchyNumberOfOpportunities,
        {{ to_float('HierarchyNumberOfWonOpportunities') }} AS hierarchyNumberOfWonOpportunities,
        {{ to_float('HierarchyAmountAllOpportunities') }} AS hierarchyAmountAllOpportunities,
        {{ to_float('HierarchyAmountWonOpportunities') }} AS hierarchyAmountWonOpportunities,
        {{ to_float('HierarchyNumberSent') }} AS hierarchyNumberSent,
        {{ to_float('HierarchyExpectedRevenue') }} AS hierarchyExpectedRevenue,
        {{ to_float('HierarchyBudgetedCost') }} AS hierarchyBudgetedCost,
        {{ to_float('HierarchyActualCost') }} AS hierarchyActualCost,
        CAST(OwnerId AS STRING) AS ownerId,
        {{ convert_yyyymmddhhmmss('CreatedDate') }} AS createdDate,
        CAST(CreatedById AS STRING) AS createdById,
        {{ convert_yyyymmddhhmmss('LastModifiedDate') }} AS lastModifiedDate,
        CAST(LastModifiedById AS STRING) AS lastModifiedById,
        {{ convert_yyyymmddhhmmss('SystemModstamp') }} AS systemModstamp,
        {{ convert_yyyymmddhhmmss('LastActivityDate') }} AS lastActivityDate,
        {{ convert_yyyymmddhhmmss('LastViewedDate') }} AS lastViewedDate,
        {{ convert_yyyymmddhhmmss('LastReferencedDate') }} AS lastReferencedDate,
        CAST(CampaignMemberRecordTypeId AS STRING) AS campaignMemberRecordTypeId,
        CAST(DB_Campaign_Tactic__c AS STRING) AS dbCampaignTactic,
        CAST(Revenue_Center__c AS STRING) AS revenueCenter,
        CAST(HubSpot_Id__c AS STRING) AS hubSpotId,
        CAST(Hubspot_Object_Id__c AS STRING) AS hubspotObjectId,
        CAST(List_IDs__c AS STRING) AS listIds,
        CAST(pi__Pardot_Campaign_Id__c AS STRING) AS piPardotCampaignId,
        CASE WHEN LOWER(TRIM(CAST(pi__Pardot_Has_Dependencies__c AS STRING))) IN ('true','t','1','y','yes') THEN TRUE
            WHEN LOWER(TRIM(CAST(pi__Pardot_Has_Dependencies__c AS STRING))) IN ('false','f','0','n','no') THEN FALSE
            ELSE NULL END AS piPardotHasDependencies
    FROM {{ source('bronze', 'salesforce_campaign') }}
)

SELECT * FROM source_data


{% if is_incremental() %}
      WHERE lastModifiedDate >= (SELECT MAX(lastModifiedDate) FROM {{ this }})
{% endif %}