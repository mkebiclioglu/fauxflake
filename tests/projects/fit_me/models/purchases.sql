{{ config(materialized='ephemeral') }}
-- built into what selects from it, never on its own: not counted as a model that builds or not
select event_id, account_id, amount from {{ ref('fct_events') }}
