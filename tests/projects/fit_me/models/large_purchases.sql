select event_id, account_id from {{ ref('purchases') }} where amount > 1000
