// The demo's example queries, a list for each example spec. scripts/demo_smoke.mjs runs every one.
window.FF_QUERIES = {
  orders: [
    ["GROUP BY ALL", "select status, count(*) as orders, sum(amount) as revenue\nfrom orders\ngroup by all\norder by orders desc;"],
    ["QUALIFY", "-- each customer's latest order\nselect customer_id, order_id, amount, ordered_at\nfrom orders\nqualify row_number() over (partition by customer_id order by ordered_at desc) = 1\norder by customer_id\nlimit 20;"],
    ["Late data", "-- rows land after their event, as the spec's lateness says\nselect\n  count(*) as rows_loaded,\n  count_if(datediff('minute', ordered_at, _loaded_at) > 60) as more_than_an_hour_late,\n  max(datediff('hour', ordered_at, _loaded_at)) as latest_hours\nfrom orders;"],
    ["Dates", "select date_trunc('week', ordered_at)::date as week, dayname(week) as starts_on,\n       count(*) as orders, round(avg(amount), 2) as avg_amount\nfrom orders\ngroup by 1\norder by 1;"],
    ["Snowflake's numbers", "select 10/4 as a, 1/3 as b, round(2.5) as c, -7 % 3 as d,\n       try_to_number('12x') as e, '2025-03-01'::date + 1 as f, current_date() as today;"],
    ["IFF and NULLs", "select iff(coupon is null, 'no coupon', 'coupon') as kind,\n       nvl(channel, 'unknown') as channel,\n       count(*) as orders,\n       listagg(distinct status, ', ') within group (order by status) as statuses\nfrom orders\ngroup by 1, 2\norder by orders desc;"],
  ],
  events: [
    ["JSON paths", "select payload:device::string as device, count(*) as events, count(distinct user_id) as users\nfrom events\ngroup by 1\norder by 2 desc;"],
    ["FLATTEN", "-- the items of purchase events, one row each\nselect f.value::string as item, count(*) as times\nfrom events, lateral flatten(input => payload:items) f\nwhere event_type = 'purchase'\ngroup by 1\norder by 2 desc;"],
    ["VARIANT", "select event_id, payload, typeof(payload:items) as items_type,\n       array_size(payload:items) as n, object_keys(payload) as keys\nfrom events\nlimit 10;"],
    ["JSON null", "-- a JSON null is a value, not SQL NULL: as on Snowflake\nselect count(*) as events,\n       count_if(payload:referrer is null) as sql_null,\n       count_if(is_null_value(payload:referrer)) as json_null\nfrom events;"],
    ["PARSE_URL", "select parse_url(payload:referrer::string):host::string as host, count(*) as events\nfrom events\nwhere payload:referrer::string is not null\ngroup by 1\norder by 2 desc\nlimit 10;"],
    ["Versions", "select split_part(payload:app_version::string, '.', 1)::int as major, count(*) as events\nfrom events\ngroup by 1\norder by 1;"],
  ],
};
