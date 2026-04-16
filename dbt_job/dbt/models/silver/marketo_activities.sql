{{
  config(
    materialized='incremental',
    incremental_strategy='merge'
  )
}}

WITH
source_data AS (
    SELECT
        {{ convert_yyyymmddhhmmss('activityDate') }} AS rawActivityDate,
        CAST(from_utc_timestamp(activityDate, 'America/New_York') AS DATE) AS activityDate,
        CAST(ActivityTypeID AS INTEGER) AS activityTypeId,
        CAST(LeadID AS INTEGER) AS leadId,
        CAST(AttributeValue AS STRING) AS attributeValue,
        CAST(AttributeID AS INTEGER) AS attributeId,
        CAST(SecondaryAttributes AS STRING) AS secondaryAttributes,
        CAST(MarketoGUID AS STRING) AS marketoGuid,
        CASE WHEN TRY_CAST(MailingID AS INTEGER) IS NOT NULL THEN CAST(MailingID AS INTEGER)
            ELSE NULL
        END AS mailingId,
        CAST(MailingName AS STRING) AS mailingName,
        CAST(Subject AS STRING) AS subject,
        CAST(StepID AS INTEGER) AS stepId,
        CAST(StepName AS STRING) AS stepName,
        CAST(CampaignID AS INTEGER) AS campaignId,
        CAST(CampaignRunID AS INTEGER) AS campaignRunId,
        CAST(TestVariant AS STRING) AS testVariant,
        CAST(ClientIP AS STRING) AS clientIp,
        CAST(UserAgent AS STRING) AS userAgent,
        -- Normalize bot activity flag
        CASE
            WHEN LOWER(CAST(IsBotActivity AS STRING)) IN ('true') THEN TRUE
            WHEN LOWER(CAST(IsBotActivity AS STRING)) IN ('false') THEN FALSE
            ELSE NULL
        END AS isBotActivity,
        CAST(BotActivityPattern AS STRING) AS botActivityPattern,
        CAST(Link AS STRING) AS link,
        CAST(Category AS STRING) AS category,
        CAST(Details AS STRING) AS details,
        CAST(Platform AS STRING) AS platform,
        -- Normalize mobile device flag
        CASE
            WHEN LOWER(CAST(IsMobileDevice AS STRING)) IN ('true') THEN TRUE
            WHEN LOWER(CAST(IsMobileDevice AS STRING)) IN ('false') THEN FALSE
            ELSE NULL
        END AS isMobileDevice,
        CAST(Device AS STRING) AS device,
        CAST(ChoiceNumber AS INTEGER) AS choiceNumber,
        CAST(Browser AS STRING) AS browser
    FROM {{ source('bronze', 'marketo_activities') }}
    WHERE ActivityTypeID IN (6,7,8,9,10,11,27,37)
)

SELECT * FROM source_data
{% if is_incremental() %}
      WHERE activityDate >= (SELECT MAX(activityDate) FROM {{ this }})
{% endif %}
