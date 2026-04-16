{{ config(
    materialized='table'
) }}

WITH joined AS (

    SELECT
        e.emailId,
        a.activityDate
    FROM {{ source('silver', 'marketo_emails') }} e
    LEFT JOIN {{ source('silver', 'marketo_activities') }} a
        ON e.emailId = a.attributeId

),

ranked AS (

    SELECT
        emailId,
        activityDate,
        ROW_NUMBER() OVER (
            PARTITION BY emailId
            ORDER BY activityDate ASC
        ) AS row_num
    FROM joined

)

SELECT
    emailId,
    activityDate AS sendDate
FROM ranked
WHERE row_num = 1