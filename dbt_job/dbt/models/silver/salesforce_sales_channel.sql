{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id'
    )
}}

WITH source_data AS (

    SELECT *
    FROM {{ source('bronze', 'salesforce_sales_channel') }}

    {% if is_incremental() %}
        WHERE to_timestamp(SystemModstamp, "yyyy-MM-dd'T'HH:mm:ss.SSSZ") >= (
            SELECT COALESCE(MAX(systemModstamp), TIMESTAMP('1900-01-01 00:00:00'))
            FROM {{ this }}
        )
    {% endif %}

),

final AS (

    SELECT
        CAST(CreatedById AS STRING) AS createdById,
        to_timestamp(CreatedDate, "yyyy-MM-dd'T'HH:mm:ss.SSSZ") AS createdDate,
        CAST(CurrencyIsoCode AS STRING) AS currencyIsoCode,

        CASE
            WHEN lower(trim(Does_This_SC_Have_a_Print_Publication__c)) = 'true' THEN TRUE
            WHEN lower(trim(Does_This_SC_Have_a_Print_Publication__c)) = 'false' THEN FALSE
            ELSE NULL
        END AS doesThisScHaveAPrintPublication,

        CAST(Id AS STRING) AS id,

        CASE
            WHEN lower(trim(IsDeleted)) = 'true' THEN TRUE
            WHEN lower(trim(IsDeleted)) = 'false' THEN FALSE
            ELSE NULL
        END AS isDeleted,

        CAST(LastModifiedById AS STRING) AS lastModifiedById,
        to_timestamp(LastModifiedDate, "yyyy-MM-dd'T'HH:mm:ss.SSSZ") AS lastModifiedDate,
        to_timestamp(LastReferencedDate, "yyyy-MM-dd'T'HH:mm:ss.SSSZ") AS lastReferencedDate,
        to_timestamp(LastViewedDate, "yyyy-MM-dd'T'HH:mm:ss.SSSZ") AS lastViewedDate,

        CAST(Name AS STRING) AS name,
        CAST(OwnerId AS STRING) AS ownerId,

        CASE
            WHEN lower(trim(Sales_Channel_Active__c)) = 'true' THEN TRUE
            WHEN lower(trim(Sales_Channel_Active__c)) = 'false' THEN FALSE
            ELSE NULL
        END AS salesChannelActive,

        CAST(Sales_Channel_Association_Societies__c AS STRING) AS salesChannelAssociationSocieties,
        CAST(Sales_Channel_Business_Relationship_Type__c AS STRING) AS salesChannelBusinessRelationshipType,
        CAST(Sales_Channel_Description__c AS STRING) AS salesChannelDescription,
        CAST(Sales_Channel_External_ID__c AS STRING) AS salesChannelExternalId,
        CAST(Sales_Channel_Original_Revenue_Center__c AS STRING) AS salesChannelOriginalRevenueCenter,
        CAST(Sales_Channel_Partner__c AS STRING) AS salesChannelPartner,
        CAST(Sales_Channel_Sales_Team__c AS STRING) AS salesChannelSalesTeam,
        CAST(Sales_Channel_Setup_Notes__c AS STRING) AS salesChannelSetupNotes,
        CAST(Sales_Channel_Short_Code__c AS STRING) AS salesChannelShortCode,
        CAST(Sales_Channel_Speciality__c AS STRING) AS salesChannelSpeciality,
        CAST(Sales_Channel_Sub_Channel__c AS STRING) AS salesChannelSubChannel,

        CASE
            WHEN lower(trim(Sales_Channel_for_Email__c)) = 'true' THEN TRUE
            WHEN lower(trim(Sales_Channel_for_Email__c)) = 'false' THEN FALSE
            ELSE NULL
        END AS salesChannelForEmail,

        CASE
            WHEN lower(trim(Sales_Channel_for_Events__c)) = 'true' THEN TRUE
            WHEN lower(trim(Sales_Channel_for_Events__c)) = 'false' THEN FALSE
            ELSE NULL
        END AS salesChannelForEvents,

        CASE
            WHEN lower(trim(Sales_Channel_for_Print__c)) = 'true' THEN TRUE
            WHEN lower(trim(Sales_Channel_for_Print__c)) = 'false' THEN FALSE
            ELSE NULL
        END AS salesChannelForPrint,

        CASE
            WHEN lower(trim(Sales_Channel_for_Social_Media__c)) = 'true' THEN TRUE
            WHEN lower(trim(Sales_Channel_for_Social_Media__c)) = 'false' THEN FALSE
            ELSE NULL
        END AS salesChannelForSocialMedia,

        CASE
            WHEN lower(trim(Sales_Channel_for_Website__c)) = 'true' THEN TRUE
            WHEN lower(trim(Sales_Channel_for_Website__c)) = 'false' THEN FALSE
            ELSE NULL
        END AS salesChannelForWebsite,

        to_timestamp(SystemModstamp, "yyyy-MM-dd'T'HH:mm:ss.SSSZ") AS systemModstamp,

        CASE
            WHEN lower(trim(To_Merge__c)) = 'true' THEN TRUE
            WHEN lower(trim(To_Merge__c)) = 'false' THEN FALSE
            ELSE NULL
        END AS toMerge,

        CAST(attributes AS STRING) AS attributes,

        current_timestamp() AS dwUpdatedAt

    FROM source_data

)

SELECT *
FROM final