{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
  )
}}

SELECT
    link_amount                      AS linkAmount,
    link_direction                   AS linkDirection,
    links                            AS links,

    next_currency_id                 AS nextCurrencyId,
    next_currency_name               AS nextCurrencyName,
    next_doc_id                      AS nextDocId,
    next_entity_id                   AS nextEntityId,
    next_entity_name                 AS nextEntityName,
    next_posting_period_id           AS nextPostingPeriodId,
    next_posting_period_name         AS nextPostingPeriodName,
    next_status                      AS nextStatus,
    next_status_name                 AS nextStatusName,
    next_subsidiary_id               AS nextSubsidiaryId,
    next_subsidiary_name             AS nextSubsidiaryName,
    CAST(next_total AS float)        AS nextTotal,
    {{ convert_mdy_slash('next_transaction_date') }} AS nextTransactionDate,
    next_transaction_id              AS nextTransactionId,
    next_transaction_number          AS nextTransactionNumber,
    next_transaction_type            AS nextTransactionType,
    next_transaction_type_name       AS nextTransactionTypeName,

    previous_currency_id           AS previousCurrencyId,
    previous_currency_name         AS previousCurrencyName,
    previous_doc_id                AS previousDocId,
    previous_entity_id             AS previousEntityId,
    previous_entity_name           AS previousEntityName,
    previous_posting_period_id     AS previousPostingPeriodId,
    previous_posting_period_name   AS previousPostingPeriodName,
    previous_status                AS previousStatus,
    previous_status_name           AS previousStatusName,
    previous_subsidiary_id         AS previousSubsidiaryId,
    previous_subsidiary_name       AS previousSubsidiaryName,
    CAST(previous_total AS float)  AS previousTotal,
    {{ convert_mdy_slash('previous_transaction_date') }} AS previousTransactionDate,
    previous_transaction_id        AS previousTransactionId,
    previous_transaction_number    AS previousTransactionNumber,
    previous_transaction_type      AS previousTransactionType,
    previous_transaction_type_name AS previousTransactionTypeName

FROM {{ source('bronze', 'netsuite_previous_transaction_line_links') }}

{% if is_incremental() %}
    WHERE {{ convert_mdy_slash('previous_transaction_date') }} >
          (
              SELECT COALESCE(MAX(previousTransactionDate), CAST('1900-01-01' AS DATE))
              FROM {{ this }}
          )
{% endif %}
