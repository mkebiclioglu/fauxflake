"""What the fitter reads off a model's SQL, checked without running a project."""

import sqlglot

from fauxflake import emulator
from fauxflake.fit import Fitter, _same_format


def parse(sql):
    return sqlglot.parse_one(sql, read="snowflake")


def fitter(**state):
    f = object.__new__(Fitter)
    f.trees, f.sql_of, f.nodes, f.tables, f.by_rel, f.relation_owner = {}, {}, {}, {}, {}, {}
    f.retyped, f.learned, f.dirty = set(), [], False
    f.links, f.relinked = {}, set()
    for key, value in state.items():
        setattr(f, key, value)
    return f


def test_time_of_day_only_from_a_date_and_a_time_joined_for_a_timestamp():
    used = lambda sql: Fitter._columns_used(parse(sql), "time_of_day")  # noqa: E731
    assert used("select to_timestamp(logdate || ' ' || logtime) from t") == ["LOGTIME"]
    assert used("select (logdate || ' ' || logtime)::timestamp from t") == ["LOGTIME"]
    # a surrogate key is a concatenation inside a cast too
    assert used("select md5(cast(coalesce(cast(a as text), 'x') || '-' || coalesce(cast(b as text), 'x') as text)) from t") == []
    assert used("select cast(a || ' ' || b as varchar) from t") == []


def test_formats_are_matched_to_the_expression_that_failed():
    tree = parse("select to_date(booked, 'MM/DD/YYYY'), to_date(split_part(week, ' - ', 2), 'MON DD, YYYY'), "
                 "to_date(right(task, 8), 'YYYYMMDD') from t")
    assert Fitter._columns_used(tree, "format", "%m/%d/%Y") == ["BOOKED"]
    assert Fitter._columns_used(tree, "format", "%b %d, %Y") == ["WEEK"]
    f = fitter(trees={"m": tree})
    assert f.split_format("m", "WEEK", "%b %d, %Y") == "%b %d, %Y - %b %d, %Y"  # every piece parses
    assert f.split_format("m", "TASK", "%Y%m%d") == "run_%Y%m%d"  # the date is how the text ends
    assert _same_format("%Y%m%d", "%Y%m%d")


def test_columns_compared_with_text_are_text():
    tree = parse("select nullif(goal, '')::float, case when role = 'CRO' then 1 end from t where id != 'Not In Calc'")
    assert Fitter._columns_used(tree, "empty") == ["GOAL"]
    assert Fitter._columns_used(tree, "literal", "CRO") == ["ROLE"]
    assert Fitter._columns_used(tree, "literal", "Not In Calc") == ["ID"]
    # a column given text to fall back on is text: in Snowflake the text would be read as the column's type
    fallback = parse("select coalesce(s2.context_ip, s2.context_request_ip, ''::varchar) as ip, ifnull(kind, 'none') as k, coalesce(n, 0) from t")
    assert Fitter._columns_used(fallback, "empty") == ["CONTEXT_IP", "CONTEXT_REQUEST_IP"]
    assert Fitter._columns_used(fallback, "literal", "none") == ["KIND"]


def test_a_number_is_not_followed_into_what_gives_back_text():
    from fauxflake.fit import _number_flow

    flow = lambda sql: [c.name for c in _number_flow(parse(sql).expressions[0].this)]  # noqa: E731
    # `coalesce(nullif(id, ''), ip_address) as id`: an id that can be empty, so text, whatever another model's `id` is
    assert flow("select coalesce(nullif(id, ''), ip_address) as id") == []
    assert flow("select case when x then name else 'unknown' end as n") == []
    assert flow("select coalesce(amount, '0') * rate as a") == ["amount", "rate"]
    assert flow("select sum(nullif(amount, '')::float) as a") == ["amount"]  # (still a number, held as text)


def test_every_column_a_model_reads_from_a_table_is_found_at_once():
    tree = parse("""
        with m as (select user_id, max(ts) as mx from "RAW".a.cfg group by 1)
        select coalesce(r.d, s.d) as d, max(coalesce(r.lowercase, s.lowercase)) as lo, s.n
        from (select s.* from "RAW".a.cfg s join m on s.user_id = m.user_id) s
        full outer join (select r.* from "RAW".b.cfg r) r on r.user_id = s.user_id group by 1""")
    f = fitter()
    assert set(f.read_through(tree, "RAW.A.CFG")) == {"USER_ID", "TS", "N", "D", "LOWERCASE"}
    assert set(f.read_through(tree, "RAW.B.CFG")) == {"D", "USER_ID", "LOWERCASE"}


def test_unlisted_columns_of_a_model_come_from_the_table_whose_star_it_selects():
    sql = """with fs as (select s.*, p.sku, row_number() over (partition by s.id order by s.t desc) as row_num
                         from RAW.BLAPI.SUBSCRIPTIONS_VERSION s
                         join RAW.STRIPE.SUBSCRIPTIONS su on su.id = s.stripe_id
                         join RAW.BLAPI.PRODUCTS p on s.product_id = p.id)
             select * from fs where row_num = 1"""
    f = fitter(by_rel={"A.B.M": "m"}, nodes={"m": {}}, sql_of={"m": sql})
    assert f.passthrough("A.B.M") == "RAW.BLAPI.SUBSCRIPTIONS_VERSION"


def test_tables_a_model_looks_up_by_name_and_does_not_find_are_generated():
    f = fitter(nodes={"model.p.focal": {"name": "focal", "database": "ANALYTICS", "relation_name": "ANALYTICS.E.FOCAL",
                                        "depends_on": {"nodes": []}}}, project_relations=set(), existing={})
    emulator.EMPTY_LOOKUPS.append(
        'select distinct table_schema as "table_schema", table_name as "table_name" from RAW.information_schema.tables '
        "where table_schema ilike 'board_prod' and table_name not in ('TRACKS', 'USERS') and lower(table_name) in ('event', 'pages')\n"
        '/* {"app": "dbt", "node_id": "model.p.focal"} */')
    try:
        assert f.looked_for("model.p.focal")
        assert set(f.tables) == {"RAW.BOARD_PROD.EVENT", "RAW.BOARD_PROD.PAGES"}
        assert not f.looked_for("model.p.focal")  # nothing more to add the second time
    finally:
        emulator.EMPTY_LOOKUPS.clear()


def test_on_dbt_2_a_lookup_is_the_model_s_whose_code_names_what_it_looks_for():
    # dbt 2.0 runs a model's lookups while compiling, with no node in the query's comment
    lookup = ('select distinct table_schema as "table_schema", table_name as "table_name" from RAW.information_schema.tables '
              "where table_schema ilike 'mm_mobile_prod' and table_name not in ('TRACKS', 'USERS')\n"
              '/* {"app": "dbt", "connection_name": "", "dbt_version": "2.0.0", "target_name": "prod"} */')
    cursor = type("C", (), {"_arrow_table": type("T", (), {"num_rows": 0})()})()
    emulator._note_empty_lookup(cursor, lookup)
    emulator._note_empty_lookup(cursor, lookup.replace("2.0.0", "1.12.0"))  # (dbt-core's own, with no model: not one)
    nodes = {"model.p.mobile": {"name": "mobile", "database": "ANALYTICS", "relation_name": "ANALYTICS.E.MOBILE", "depends_on": {"nodes": []},
                                "raw_code": '{% set r = get_rudder_relations(schema=["mm_mobile_prod"]) %}'},
             "model.p.other": {"name": "other", "database": "ANALYTICS", "relation_name": "ANALYTICS.E.OTHER", "depends_on": {"nodes": []},
                               "raw_code": '{% set r = get_rudder_relations(schema=["portal_prod"]) %}'}}
    f = fitter(nodes=nodes, project_relations=set(), existing={})
    try:
        assert emulator.EMPTY_LOOKUPS == [lookup]
        assert not f.looked_for("model.p.other")
        assert f.looked_for("model.p.mobile")
        assert set(f.tables) == {"RAW.MM_MOBILE_PROD.EVENT"}
    finally:
        emulator.EMPTY_LOOKUPS.clear()


def test_a_cast_teaches_only_about_what_it_reads_as_it_is():
    tree = parse("select split_part(regexp_substr(q, 'auc=[0-9]+'), '=', 2)::int, coalesce(o.f:at_risk, false)::boolean, "
                 "coalesce(o.f:n::int, m), (a + b)::float from o")
    reads = [leaf.sql(dialect="snowflake") for cast in tree.find_all(sqlglot.exp.Cast) for leaf in Fitter._cast_reads(cast.this)]
    assert "q" not in reads
    assert {"a", "b"} <= set(reads)
    assert any("at_risk" in r for r in reads)


def test_a_field_cast_to_a_number_or_a_boolean_is_generated_as_one():
    tables = {"RAW.Z.O": {"columns": {"F": {"gen": "object", "fields": {
        "at_risk": {"gen": "template", "template": "at_risk_{hex}"}, "n": {"gen": "template", "template": "n_{hex}"}}}}}}
    f = fitter(tables=tables)
    f.sources_of = lambda uid: ["RAW.Z.O"]
    tree = parse("select coalesce(o.f:at_risk, false)::boolean, o.f:n::int from RAW.Z.O o")
    for cast in tree.find_all(sqlglot.exp.Cast):
        hint = "BOOLEAN" if cast.to.is_type("boolean") else "DOUBLE"
        for leaf in Fitter._cast_reads(cast.this):
            assert f.retype_field("m", leaf, hint)
    fields = tables["RAW.Z.O"]["columns"]["F"]["fields"]
    assert fields["at_risk"]["type"] == "BOOLEAN" and fields["n"]["type"] == "BIGINT"


def test_a_column_missing_from_a_subquery_belongs_to_the_table_whose_star_it_selects():
    tree = parse("""with mt as (select user_id, max(ts) as mx from "RAW".a.cfg group by 1)
        select coalesce(r.installation, null) from (select s.* from "RAW".a.cfg s join mt on s.user_id = mt.user_id) s
        full outer join (select r.* from "RAW".b.cfg r join mt on r.user_id = mt.user_id) r on r.user_id = s.user_id""")
    tables = {"RAW.A.CFG": {"columns": {}}, "RAW.B.CFG": {"columns": {}}}
    f = fitter(trees={"m": tree}, tables=tables, existing={}, pending={}, unions={})
    f.add_column = lambda table, col: tables[table]["columns"].setdefault(col, {}) is not None
    assert f.missing_column("m", 'Values list "R" does not have a column named "INSTALLATION"')
    assert "INSTALLATION" in tables["RAW.B.CFG"]["columns"] and "INSTALLATION" not in tables["RAW.A.CFG"]["columns"]


def test_an_ambiguous_column_stays_with_the_table_a_model_names_it_with():
    freemium = parse('select s.*, charge as stripe_charge_id from "RAW".blapi.subs s left join "RAW".stripe.invoices on invoices.sub = s.id')
    invoices = parse('select invoices.charge, invoices.id from "RAW".stripe.invoices')
    free = {"gen": "template", "template": "charge_{hex}"}
    tables = {"RAW.BLAPI.SUBS": {"columns": {"CHARGE": dict(free)}}, "RAW.STRIPE.INVOICES": {"columns": {"CHARGE": dict(free)}}}
    f = fitter(trees={"a": freemium, "b": invoices}, sql_of={"a": freemium.sql().upper(), "b": invoices.sql().upper()}, tables=tables)
    assert f.ambiguous_column("a", "Ambiguous reference to column name \"CHARGE\" (use: 'S.CHARGE' or 'INVOICES.CHARGE')")
    assert "CHARGE" in tables["RAW.STRIPE.INVOICES"]["columns"] and "CHARGE" not in tables["RAW.BLAPI.SUBS"]["columns"]


def test_pieces_of_a_text_read_as_numbers_are_generated_as_numbers():
    tables = {"RAW.A.RELEASES": {"columns": {"VERSION": {"gen": "template", "template": "version_{hex}"}}}}
    tree = parse("select split_part(version, '.', 1)::number as major, split_part(version, '.', 3)::number as patch from RAW.A.RELEASES")
    f = fitter(trees={"m": tree}, tables=tables)
    f.sources_of = lambda uid: ["RAW.A.RELEASES"]
    assert f.split_numbers("m")
    assert tables["RAW.A.RELEASES"]["columns"]["VERSION"]["template"] == "{n}.{n}.{n}"


def test_an_error_inside_a_view_is_offered_to_the_view():
    nodes = {"model.p.child": {"resource_type": "model", "depends_on": {"nodes": ["model.p.view"]}},
             "model.p.view": {"resource_type": "model", "config": {"materialized": "view"}, "depends_on": {"nodes": []},
                              "compiled_code": "select 1"}}
    f = fitter(nodes=nodes)
    asked = []
    f.learn = lambda uid, message: asked.append(uid) or True
    assert f.learn_upstream("model.p.child", "Conversion Error")
    assert asked == ["model.p.view"]


def test_a_function_that_iterates_a_field_gets_an_array_in_that_field():
    from types import SimpleNamespace

    from fauxflake import objects

    tables = {"RAW.GA.EVENTS": {"columns": {"VALUE": {"gen": "array", "fields": {"key": "text", "value": "text"}}}}}
    tree = parse('select "PREP".s.parse_array(value[\'event_params\'])::variant as p from RAW.GA.EVENTS')
    emu = SimpleNamespace(_fs=SimpleNamespace(results_cache={objects._KEY: SimpleNamespace(functions={"PARSE_ARRAY": 1})}))
    f = fitter(trees={"m": tree}, tables=tables, emu=emu)
    f.sources_of, f._ancestors, f.origins = (lambda uid: ["RAW.GA.EVENTS"]), (lambda uid: set()), (lambda uid, name, depth=0: [name])
    assert f.udf_input("m", "Python exception occurred while executing the UDF: TypeError: cannot read property 'Symbol.iterator' of undefined")
    column = tables["RAW.GA.EVENTS"]["columns"]["VALUE"]
    assert column["gen"] == "object" and column["fields"]["event_params"]["gen"] == "array"


def test_a_test_on_a_column_the_model_renames_away_fails_everywhere():
    sql = "with source as (select * from RAW.A.T), renamed as (select status_id::number as id, status::number as status from source) select * from renamed"
    nodes = {"model.p.m": {"resource_type": "model"}}
    f = fitter(nodes=nodes, sql_of={"model.p.m": sql})
    test = {"attached_node": "model.p.m", "depends_on": {"nodes": ["model.p.m"]}}
    assert f.output_columns("model.p.m") == ["ID", "STATUS"]
    assert f.test_names_a_column_the_model_does_not_write(test, 'Referenced column "STATUS_ID" not found in FROM clause!')
    assert not f.test_names_a_column_the_model_does_not_write(test, 'Referenced column "STATUS" not found in FROM clause!')
    f = fitter(nodes=nodes, sql_of={"model.p.m": "select * from RAW.A.T"})
    assert f.output_columns("model.p.m") is None


def test_columns_read_past_a_written_out_listing_are_found_at_once():
    tree = parse("""with d as (select "ID", "TYPE", max(up) as valid_from from RAW.A.MEMBERS group by "ID", "TYPE"),
        renamed as (select id::number as member_id, type as member_type, requested_at::timestamp as requested_at,
                           expires_at::timestamp as expires_at, ldap::boolean as has_ldap, valid_from from d)
        select * from renamed""")
    f = fitter()
    ctes = {c.alias.upper(): c.this for c in tree.find_all(sqlglot.exp.CTE)}
    assert f.read_past_a_listing(tree, ctes, "RAW.A.MEMBERS", "REQUESTED_AT") == ["REQUESTED_AT", "EXPIRES_AT", "LDAP"]


def test_a_model_that_renames_columns_is_not_a_select_star_of_its_source():
    renames = "with source as (select email, optedout as opted_out from RAW.R.DATA) select * from source"
    stars = "with source as (select * from RAW.R.OPTOUTS) select * from source"
    f = fitter(by_rel={"A.B.X": "x", "A.B.Y": "y"}, nodes={"x": {}, "y": {}}, sql_of={"x": renames, "y": stars})
    assert f.passthrough("A.B.X") is None
    assert f.passthrough("A.B.Y") == "RAW.R.OPTOUTS"


def test_a_bare_column_is_not_looked_for_in_a_cte_that_lists_its_columns():
    tree = parse("""with sdd as (select server_id, min(ts) as first_active from "RAW".a.details group by 1)
        select coalesce(user_id, context_traits_server) as server_id, max(first_active) from "RAW".b.events join sdd on sdd.server_id = user_id group by 1""")
    tables = {"RAW.A.DETAILS": {"columns": {}}, "RAW.B.EVENTS": {"columns": {}}}
    f = fitter(trees={"m": tree}, tables=tables, existing={}, pending={}, unions={})
    f.add_column = lambda table, col: tables[table]["columns"].setdefault(col, {}) is not None
    assert f.missing_column("m", 'Referenced column "CONTEXT_TRAITS_SERVER" not found in FROM clause!')
    assert "CONTEXT_TRAITS_SERVER" in tables["RAW.B.EVENTS"]["columns"] and "CONTEXT_TRAITS_SERVER" not in tables["RAW.A.DETAILS"]["columns"]


def test_a_column_read_as_an_address_is_generated_as_addresses():
    tree = parse("select parse_ip(source_ip, 'inet')['ip_fields'][0]::number as n from pings")
    tables = {"RAW.V.PINGS": {"columns": {"SOURCE_IP": {"gen": "dist", "type": "BIGINT"}}}}
    f = fitter(trees={"m": tree}, tables=tables)
    f.sources_of, f.origins = (lambda uid: ["RAW.V.PINGS"]), (lambda uid, name, depth=0, strict=False: [name])
    assert f.parsed_as_ip("m")
    assert tables["RAW.V.PINGS"]["columns"]["SOURCE_IP"] == {"gen": "ip"}


def test_an_id_compared_with_a_text_id_is_text_too():
    tree = parse("select o.id from opps o join accounts a on o.partner_account = a.dim_crm_account_id")
    tables = {"RAW.S.OPPS": {"columns": {"PARTNER_ACCOUNT": {"gen": "dist", "type": "BIGINT", "p": [0, 1], "v": [1, 9]}}},
              "RAW.S.ACCOUNTS": {"columns": {"DIM_CRM_ACCOUNT_ID": {"gen": "template", "template": "id_{hex}"}}}}
    f = fitter(trees={"m": tree}, tables=tables, existing={}, pending={}, bounds={})
    f.sources_of, f.origins = (lambda uid: list(tables)), (lambda uid, name, depth=0, strict=False: [name])
    f.real_tables = lambda tree, ctes: set()
    assert not f.cast_to_a_number("m", "DIM_CRM_ACCOUNT_ID")
    assert f.compared_with_a_hash("m", "DIM_CRM_ACCOUNT_ID", "text")
    assert tables["RAW.S.OPPS"]["columns"]["PARTNER_ACCOUNT"]["type"] == "VARCHAR"
    assert tables["RAW.S.ACCOUNTS"]["columns"]["DIM_CRM_ACCOUNT_ID"]["gen"] == "template"
    assert f.cast_to_a_number("n", "X") is False
    f.trees["n"] = parse("select x::int + 1 from t")
    assert f.cast_to_a_number("n", "X")


def test_columns_pivoted_from_a_lookup_come_from_the_entries_of_a_json_document():
    import json

    source = parse("""
        with source as (select * from "RAW".yaml.metrics),
        intermediate as (select d.value as data_by_row, uploaded_at from source, lateral flatten(input => parse_json(jsontext), outer => true) d),
        renamed as (select data_by_row['key_path']::text as metrics_path,
                           array_contains('health'::variant, data_by_row['indicator']) as is_health from intermediate)
        select * from renamed""")
    dim = parse("""
        with latest as (select * from "PREP".s.metrics_source qualify max(uploaded_at) over () = uploaded_at),
        metric as (select metrics_path as metrics_path, ifnull(is_health, false) as is_health from latest)
        select metric.metrics_path, metric.is_health from metric""")
    child = parse('select "counts.pushes" as pushes, "stage.manage.events" as events, namespace_id from "PREP".s.wide')
    nodes = {
        "model.p.metrics_source": {"name": "metrics_source", "resource_type": "model", "depends_on": {"nodes": []}},
        "model.p.dim_metric": {"name": "dim_metric", "resource_type": "model", "depends_on": {"nodes": ["model.p.metrics_source"]}},
        "model.p.wide": {"name": "wide", "resource_type": "model", "depends_on": {"nodes": ["model.p.dim_metric"]}, "raw_code":
                         """{% set names = dbt_utils.get_column_values(table=ref ('dim_metric'), where="is_health = TRUE", column='metrics_path', default=['']) %}
                         select id, {{ dbt_utils.pivot('ping_name', names, then_value='counter_value') }} from joined group by 1"""},
        "model.p.child": {"name": "child", "resource_type": "model", "depends_on": {"nodes": ["model.p.wide"]}},
    }
    tables = {"RAW.YAML.METRICS": {"columns": {"JSONTEXT": {"gen": "object", "fields": {}, "type": "VARCHAR"}}}}
    f = fitter(trees={"model.p.metrics_source": source, "model.p.dim_metric": dim, "model.p.child": child}, nodes=nodes, tables=tables,
               by_rel={"PREP.S.METRICS_SOURCE": "model.p.metrics_source"})
    f.sources_of = lambda uid: ["RAW.YAML.METRICS"]
    assert f.element_field("model.p.dim_metric", "METRICS_PATH") == ("RAW.YAML.METRICS", "JSONTEXT", "key_path", None)
    assert f.pivoted_upstream("model.p.child", 'Binder Error: Referenced column "stage.manage.events" not found in FROM clause!')
    held = tables["RAW.YAML.METRICS"]["columns"]["JSONTEXT"]
    assert held["gen"] == "constant" and json.loads(held["value"]) == [
        {"key_path": "counts.pushes", "indicator": ["health"]}, {"key_path": "stage.manage.events", "indicator": ["health"]}]
    assert not f.pivoted_upstream("model.p.child", 'Binder Error: Referenced column "stage.manage.events" not found in FROM clause!')


def test_an_end_known_only_by_name_comes_after_its_start():
    from fauxflake.init import guess, periods_have_length

    columns = {c: guess(c, "DATE") for c in ("TERM_START_DATE", "TERM_END_DATE", "EFFECTIVESTARTDATE", "EFFECTIVEENDDATE", "WEEKEND_DATE", "CREATED_DATE")}
    assert periods_have_length(columns) == ["TERM_END_DATE", "EFFECTIVEENDDATE"]
    assert min(columns["TERM_END_DATE"]["seconds"]) > max(columns["TERM_START_DATE"]["seconds"])
    assert columns["WEEKEND_DATE"] == columns["CREATED_DATE"]
    assert periods_have_length(columns) == []  # once


def test_a_lookup_that_found_nothing_gives_periods_a_length():
    tables = {"RAW.Z.CHARGE": {"columns": {"STARTDATE": {"gen": "time_offset", "p": [0, 1], "seconds": [0, 9]},
                                           "ENDDATE": {"gen": "time_offset", "p": [0, 1], "seconds": [0, 9]}}}}
    nodes = {"model.p.years": {"name": "years", "resource_type": "model", "depends_on": {"nodes": []}},
             "model.p.mart": {"name": "mart", "resource_type": "model", "depends_on": {"nodes": ["model.p.years"]},
                              "raw_code": "{% set years = dbt_utils.get_column_values(table=ref('years'), column='fiscal_year') %}"}}
    f = fitter(nodes=nodes, tables=tables)
    f.sources_of = lambda uid: ["RAW.Z.CHARGE"]
    assert not f.empty_lookup("model.p.mart", "Database Error: something else")
    assert f.empty_lookup("model.p.mart", "Compilation Error in model mart\n  'NoneType' object is not iterable")
    assert tables["RAW.Z.CHARGE"]["columns"]["ENDDATE"]["seconds"][0] == 30 * 86400 and f.retyped == {"RAW.Z.CHARGE"}


def test_a_snapshot_keeps_a_column_its_model_no_longer_writes():
    class Duck:
        def __init__(self):
            self.ran = []

        def execute(self, sql):
            self.ran.append(sql)
            return self

        def fetchall(self):
            return [("ID", "BIGINT"), ("DBT_VALID_TO", "TIMESTAMP")]

    nodes = {"snapshot.p.arr": {"name": "arr", "resource_type": "snapshot"}}
    f = fitter(nodes=nodes, by_rel={"SNAP.S.ARR": "snapshot.p.arr"}, existing={}, pending={}, unions={},
               emu=type("Emu", (), {"duck": Duck()})())
    f.passthrough = lambda fq: None
    assert f.blameable("SNAP.S.ARR") and f.blame("SNAP.S.ARR", "BILLING_COUNTRY")
    assert f.existing["SNAP.S.ARR"] == {"columns": {"ID": "BIGINT", "DBT_VALID_TO": "TIMESTAMP", "BILLING_COUNTRY": "VARCHAR"}, "as": "table",
                                        "keeps": ["BILLING_COUNTRY"]}  # what a fresh build of the snapshot gets back


def test_a_built_union_passes_what_its_children_read_to_the_tables_it_lists(tmp_path):
    import types

    child = parse("""
        with latest as (select user_id as server_id, max(u.ts) as max_ts from "A".e.flags u group by 1)
        select ts, enabled, user_id from "A".e.flags f join latest on f.user_id = latest.server_id and latest.max_ts = f.ts""")
    nodes = {"model.p.flags": {"relation_name": '"A".e.flags', "raw_code": "{{ union_relations(relations) }}", "resource_type": "model",
                               "package_name": "p", "original_file_path": "models/flags.sql", "depends_on": {"nodes": []}},
             "model.p.child": {"relation_name": '"A".m.child', "raw_code": "", "resource_type": "model",
                               "depends_on": {"nodes": ["model.p.flags"]}}}
    (tmp_path / "compiled" / "p" / "models").mkdir(parents=True)
    (tmp_path / "compiled" / "p" / "models" / "flags.sql").write_text(
        'with a as (select cast("_LOADED_AT" as timestamp) as "_LOADED_AT" from "RAW".prod.flags) select * from a')
    f = fitter(nodes=nodes, trees={"model.p.child": child, "model.p.flags": None}, by_rel={"A.E.FLAGS": "model.p.flags"},
               tables={"RAW.PROD.FLAGS": {"columns": {"_LOADED_AT": {"gen": "loaded_at"}}}}, pending={}, existing={}, unions={},
               project=types.SimpleNamespace(target_path=tmp_path),
               emu=types.SimpleNamespace(duck=types.SimpleNamespace(execute=lambda sql: None)))
    f.sketch = lambda uid: "not sql ("
    assert f.blameable("A.E.FLAGS") and f.blame("A.E.FLAGS", "TS")
    assert {"TS", "ENABLED", "USER_ID"} <= set(f.tables["RAW.PROD.FLAGS"]["columns"])


def test_a_row_a_day_for_each_group_that_did_not_finish_gets_fewer_groups():
    tree = parse("""
        with firsts as (select coalesce(user_id, anonymous_id) as server_id, plugin_version, min(ts) as first_seen
                        from "RAW".p.events group by 1, 2)
        select d.date, f.server_id, f.plugin_version, count(*) from analytics.util.dates d
        join firsts f on d.date >= f.first_seen group by 1, 2, 3""")
    columns = {"USER_ID": {"gen": "dist", "type": "BIGINT", "p": [0, 1], "v": [1, 1000]},
               "ANONYMOUS_ID": {"gen": "template", "template": "anonymous_id_{hex}"},
               "PLUGIN_VERSION": {"gen": "template", "template": "plugin_version_{hex}"},
               "ID": {"gen": "template", "template": "id_{hex}", "unique": True},
               "TS": {"gen": "event_time"}}
    f = fitter(trees={"m": tree}, tables={"RAW.P.EVENTS": {"columns": columns}})
    f.sources_of, f.origins = lambda uid: ["RAW.P.EVENTS"], lambda uid, name: [name]
    assert f.runaway("m", "Out of Memory Error: failed to offload data block")
    assert columns["USER_ID"]["v"] == [1, 50]
    assert len(columns["PLUGIN_VERSION"]["values"]) == len(columns["ANONYMOUS_ID"]["values"]) == 6
    assert columns["ID"]["gen"] == "template" and columns["TS"] == {"gen": "event_time"}
    # joined on a key, a model that runs out of room is not a row a day for each group
    g = fitter(trees={"m": parse('select a.k, count(*) from "RAW".p.events a join "RAW".p.events b on a.k = b.k group by 1')},
               tables={"RAW.P.EVENTS": {"columns": {"K": {"gen": "template", "template": "k_{hex}"}}}})
    g.sources_of, g.origins = lambda uid: ["RAW.P.EVENTS"], lambda uid, name: [name]
    assert not g.runaway("m", "Out of Memory Error") and g.tables["RAW.P.EVENTS"]["columns"]["K"]["gen"] == "template"


def test_a_column_computed_beside_a_star_is_not_read_from_the_table():
    tree = parse("""
        with subs as (select s.*, p.sku, row_number() over (partition by s.id order by s.tx desc) as row_num
                      from "RAW".b.subs s join "RAW".b.products p on s.product_id = p.id)
        select * from subs where row_num = 1 and state = 'active'""")
    read = fitter().read_through(tree, "RAW.B.SUBS")
    assert "ROW_NUM" not in read and "SKU" not in read
    assert {"ID", "TX", "PRODUCT_ID", "STATE"} <= set(read)


def test_reading_again_replaces_what_was_only_guessed_even_after_a_cast_retyped_it():
    def source(name):
        return {"database": "RAW", "schema": "S", "name": name, "identifier": name, "columns": {}}

    manifest = {
        "sources": {"source.p.s.events": source("events")},
        "nodes": {"model.p.m": {"resource_type": "model", "depends_on": {"nodes": []}, "relation_name": "A.B.M", "compiled_code": """
            select user_id, kind, amount from raw.s.events where kind = 'signup' and user_id = 'u_17'"""}},
    }
    columns = {"USER_ID": {"gen": "dist", "type": "VARCHAR", "p": [0, 1], "v": [1, 1000]},  # guessed a number, then cast to text
               "KIND": {"gen": "template", "template": "kind_{hex}"},
               "AMOUNT": {"gen": "dist", "type": "DECIMAL(18,2)", "p": [0, 0.5, 1], "v": [0, 20, 500]}}
    f = fitter(spec={"dbt": {"database": "A"}}, tables={"RAW.S.EVENTS": {"columns": columns}}, log=lambda *a: None)
    f.read_again(manifest, None)
    assert set(columns["USER_ID"]["values"]) >= {"u_17"} and set(columns["KIND"]["values"]) >= {"signup"}
    assert columns["AMOUNT"]["gen"] == "dist" and f.dirty and f.retyped == {"RAW.S.EVENTS"}


def test_a_value_of_the_wrong_kind_is_not_taken_for_sql_that_does_not_parse():
    f = fitter(tables={"RAW.Z.TICKETS": {"columns": {}}}, sql_of={"m": 'select array_to_string(custom_fields, \',\') from "RAW".z.tickets'},
               nodes={"m": {"name": "m", "depends_on": {"macros": []}}})
    f.columns_children_read = lambda uid: ["TICKET_ID"]
    assert not f.jinja_columns("m", 'Conversion Error: Expected ARRAY, but got VARCHAR: "custom_fields_3b22"')
    assert f.jinja_columns("m", "Parser Error: syntax error at or near 'from'") and "TICKET_ID" in f.tables["RAW.Z.TICKETS"]["columns"]


def test_an_end_kept_in_a_document_comes_after_a_start_kept_in_a_column():
    from fauxflake.init import WEEK, guess, periods_have_length

    columns = {"CURRENT_PERIOD_START": {"gen": "time_offset", **WEEK}, "CREATED": {"gen": "time_offset", **WEEK},
               "METADATA": {"gen": "object", "fields": {"cws-license-end-date": {"gen": "time_offset", "epoch": True, **WEEK},
                                                        "license-start-date": {"gen": "time_offset", "format": "%Y-%m-%d", **WEEK},
                                                        "friend": guess("friend", None)}}}
    assert periods_have_length(columns) == ["METADATA.cws-license-end-date"]
    fields = columns["METADATA"]["fields"]
    assert min(fields["cws-license-end-date"]["seconds"]) > max(columns["CURRENT_PERIOD_START"]["seconds"])
    assert fields["cws-license-end-date"]["epoch"] and fields["license-start-date"]["seconds"] == WEEK["seconds"]
    assert columns["CREATED"]["seconds"] == WEEK["seconds"]


class _Places:
    def __init__(self, places):
        self.places = places

    def place(self, uid, column):
        return self.places.get((uid, column.upper()))


def test_a_written_out_test_that_counts_rows_for_one_parent_limits_them():
    tables = {"RAW.S.ITEMS": {"columns": {"SUBSCRIPTION": {"gen": "fk", "ref": "RAW.S.SUBS", "skew": 1.5}, "ID": {"gen": "sequence"}}}}
    f = fitter(tables=tables, by_rel={"A.CI.STG_ITEMS": "model.p.stg_items", "A.CI.STG_PRODUCTS": "model.p.stg_products"})
    places = _Places({("model.p.stg_items", "SUBSCRIPTION_ID"): ("RAW.S.ITEMS", "SUBSCRIPTION", "")})
    sql = """select si.subscription_id, count(si.item_id) from a.ci.stg_items si left join a.ci.stg_products p on si.product_id = p.product_id
             where p.name not ilike '%cloud%' group by subscription_id having count(si.item_id) > 2"""
    node = {"name": "max_two", "resource_type": "test"}
    assert f.learn_from_singular(node, places, sql) and tables["RAW.S.ITEMS"]["columns"]["SUBSCRIPTION"]["per_parent"] == 2
    assert not f.learn_from_singular(node, places, sql)  # once
    assert not f.learn_from_singular({**node, "test_metadata": {"name": "unique"}}, places, sql)


def test_a_written_out_test_that_returns_rows_out_of_order_orders_the_two_times():
    week = {"gen": "time_offset", "p": [0, 0.5, 1], "seconds": [0, 86400, 604800]}
    tables = {"RAW.S.SUBS": {"columns": {"STARTED": dict(week), "ENDED": dict(week), "N": {"gen": "dist", "type": "BIGINT", "p": [0, 1], "v": [1, 9]}}}}
    f = fitter(tables=tables, by_rel={"A.CI.STG_SUBS": "model.p.stg_subs"})
    places = _Places({("model.p.stg_subs", "START_AT"): ("RAW.S.SUBS", "STARTED", ""), ("model.p.stg_subs", "END_AT"): ("RAW.S.SUBS", "ENDED", "")})
    assert f.learn_from_singular({"name": "start_before_end"}, places, "select * from a.ci.stg_subs where start_at > end_at")
    columns = tables["RAW.S.SUBS"]["columns"]
    assert min(columns["ENDED"]["seconds"]) > max(columns["STARTED"]["seconds"]) and columns["STARTED"] == week
    assert not f.learn_from_singular({"name": "start_before_end"}, places, "select * from a.ci.stg_subs where start_at > end_at")


def test_columns_that_are_unique_together_change_as_little_as_they_can():
    from fauxflake.init import unique_together

    day = {"gen": "event_time", "type": "DATE"}
    kind = {"gen": "categorical", "values": {"a": 0.5, "b": 0.5}}
    table = {"columns": {"DAY": dict(day), "KIND": dict(kind), "NOTE": {"gen": "template", "templates": ["x-{hex}"]}}}
    assert unique_together(table, ["DAY", "KIND"]) == "one row a day for each value of KIND" and table["grain"] == ["DAY", "KIND"]
    assert unique_together(table, ["DAY", "KIND"]) is None  # once
    table = {"columns": {"LICENSE": {"gen": "pool", "pool": "license", "size": 200}, "REQUEST": {"gen": "fk", "ref": "RAW.S.R"}}}
    assert unique_together(table, ["LICENSE", "REQUEST"]) and table["columns"]["LICENSE"] == {"gen": "template", "template": "license_{hex}"}
    table = {"columns": {"ID": {"gen": "sequence"}, "KIND": dict(kind)}}
    assert unique_together(table, ["ID", "KIND"]) is None and "grain" not in table  # the key is unique by itself
    table = {"columns": {"AT": {"gen": "time_offset", "p": [0, 1], "seconds": [0, 9]}, "KIND": dict(kind)}}
    assert unique_together(table, ["AT", "KIND"]) and table["columns"]["AT"]["every_days"] == 1
    assert unique_together(table, ["AT", "MISSING"]) is None


def test_a_test_that_returns_repeats_is_followed_up_to_the_table_that_holds_the_columns():
    table = {"columns": {"DATE": {"gen": "event_time", "type": "DATE"}, "USAGE_TYPE": {"gen": "categorical", "values": {"compute": 1, "storage": 1}}}}
    nodes = {"model.p.daily_rates": {"name": "daily_rates", "depends_on": {"nodes": ["model.p.stg_rates", "model.p.other"]}},
             "model.p.stg_rates": {"name": "stg_rates", "depends_on": {"nodes": ["source.p.s.rates"]}},
             "model.p.other": {"name": "other", "depends_on": {"nodes": []}}}
    f = fitter(tables={"SNOWFLAKE.O.RATES": table}, nodes=nodes, by_rel={"A.CI.DAILY_RATES": "model.p.daily_rates"})
    places = _Places({("model.p.daily_rates", "USAGE_TYPE"): ("SNOWFLAKE.O.RATES", "USAGE_TYPE", ""),  # its date comes from a spine
                      ("model.p.stg_rates", "DATE"): ("SNOWFLAKE.O.RATES", "DATE", ""),
                      ("model.p.stg_rates", "USAGE_TYPE"): ("SNOWFLAKE.O.RATES", "USAGE_TYPE", "")})
    sql = "select date, usage_type from a.ci.daily_rates group by 1, 2 having count(*) > 1"
    assert f.learn_from_singular({"name": "assert_unique_daily_rates"}, places, sql)
    assert table["grain"] == ["DATE", "USAGE_TYPE"] and f.retyped == {"SNOWFLAKE.O.RATES"}
    assert not f.learn_from_singular({"name": "assert_unique_daily_rates"}, places, sql)
    generic = {"name": "combo", "attached_node": "model.p.stg_rates", "depends_on": {"nodes": ["model.p.stg_rates"]},
               "test_metadata": {"name": "unique_combination_of_columns", "kwargs": {"combination_of_columns": ["date", "usage_type"]}}}
    assert not f.learn_from_test(generic, places)  # already so


def test_a_number_type_does_not_outlive_the_guess_that_gave_it():
    tables = {"RAW.S.LEADS": {"columns": {
        "ID": {"gen": "hash_id"},
        "LEADID": {"gen": "pool", "pool": "sfid", "size": 600, "type": "BIGINT"},
        "OWNER": {"gen": "fk", "ref": "RAW.S.LEADS", "type": "BIGINT"},
        "RANK": {"gen": "categorical", "values": {"1": 0.5, "2": 0.5}, "type": "BIGINT"},
        "NOTE": {"gen": "template", "template": "note_{hex}", "type": "VARCHAR"},
        "N": {"gen": "template", "template": "{n}", "type": "BIGINT"}}}}
    f = fitter(tables=tables)
    f.repair()
    columns = tables["RAW.S.LEADS"]["columns"]
    assert "type" not in columns["LEADID"] and "type" not in columns["OWNER"]
    assert columns["RANK"]["type"] == "BIGINT" and columns["NOTE"]["type"] == "VARCHAR" and columns["N"]["type"] == "BIGINT"


def test_the_sql_of_a_test_declared_in_a_yml_is_found_in_its_folder(tmp_path):
    class Project:
        target_path = tmp_path

    folder = tmp_path / "compiled" / "p" / "models" / "spend.yml"
    folder.mkdir(parents=True)
    (folder / "unique_spend_id.sql").write_text("select 1;\n")
    f = fitter()
    node = {"package_name": "p", "original_file_path": "models/spend.yml", "name": "unique_spend_id", "alias": "unique_spend_id"}
    assert f._compiled(Project, node) == "select 1"
    assert f._compiled(Project, {**node, "name": "other", "alias": "other"}) is None
    assert f._compiled(Project, {**node, "compiled_code": "select 2;"}) == "select 2"


def test_a_shared_id_read_as_a_number_becomes_numbers_in_every_table_that_shares_it():
    tables = {
        "RAW.S.MEMBERS": {"columns": {"LEADID": {"gen": "pool", "pool": "sfid", "size": 600}}},
        "RAW.S.LEADS": {"columns": {"SFID": {"gen": "template", "template": "sfid_{n}"}, "NAME": {"gen": "template", "template": "name_{hex}"}}},
        "RAW.S.TASKS": {"columns": {"WHO": {"gen": "pool", "pool": "sfid", "size": 600}, "OWNER": {"gen": "pool", "pool": "owner", "size": 200}}},
    }
    f = fitter(tables=tables)
    f.sources_of, f.origins = lambda uid: ["RAW.S.MEMBERS"], lambda uid, name, strict=False: [name]
    assert f.retype_column("model.p.m", "LEADID", "BIGINT")
    assert tables["RAW.S.MEMBERS"]["columns"]["LEADID"] == {"gen": "pool", "pool": "sfid", "size": 600, "numeric": True}
    assert tables["RAW.S.TASKS"]["columns"]["WHO"]["numeric"] and "numeric" not in tables["RAW.S.TASKS"]["columns"]["OWNER"]
    assert tables["RAW.S.LEADS"]["columns"]["SFID"] == {"gen": "dist", "type": "BIGINT", "p": [0, 1], "v": [1, 1000], "unique": True}
    assert tables["RAW.S.LEADS"]["columns"]["NAME"]["gen"] == "template"
    assert f.retyped == {"RAW.S.MEMBERS", "RAW.S.LEADS", "RAW.S.TASKS"}
    assert not f.retype_column("model.p.m", "LEADID", "BIGINT")  # once


def test_an_aggregate_refused_in_a_where_gives_the_stand_in_the_column_it_lacks():
    tree = parse("""select * from "RAW".b.customers where updated_at >= (select max(updated_at) from "ANALYTICS".blapi.customers_blapi)""")
    f = fitter(trees={"m": tree}, existing={"ANALYTICS.BLAPI.CUSTOMERS_BLAPI": {"columns": {"ID": "BIGINT"}}}, nodes={"m": {"name": "customers_blapi"}})
    f.create_existing = lambda fq: None
    assert not f.aggregate_out_of_place("m", "Binder Error: something else")
    assert f.aggregate_out_of_place("m", "Binder Error: WHERE clause cannot contain aggregates!")
    assert set(f.existing["ANALYTICS.BLAPI.CUSTOMERS_BLAPI"]["columns"]) == {"ID", "UPDATED_AT"}
    assert not f.aggregate_out_of_place("m", "Binder Error: WHERE clause cannot contain aggregates!")  # once


def test_reading_again_leaves_what_a_failed_build_taught():
    manifest = {
        "sources": {"source.p.s.plan": {"database": "RAW", "schema": "S", "name": "plan", "identifier": "plan", "columns": {}},
                    "source.p.s.actual": {"database": "RAW", "schema": "S", "name": "actual", "identifier": "actual", "columns": {}}},
        "nodes": {"model.p.m": {"resource_type": "model", "depends_on": {"nodes": []}, "relation_name": "A.B.M", "compiled_code": """
            select p.month, a.total from raw.s.plan p join raw.s.actual a on a.month = p.month"""}},
    }
    month = {"gen": "time_offset", "type": "DATE", "p": [0, 0.5, 1], "seconds": [0, 86400, 604800]}  # a build retyped it: `month::date`
    tables = {"RAW.S.PLAN": {"columns": {"MONTH": dict(month)}}, "RAW.S.ACTUAL": {"columns": {"MONTH": dict(month), "TOTAL": {"gen": "template", "template": "total_{hex}"}}}}
    f = fitter(spec={"dbt": {"database": "A"}}, tables=tables, log=lambda *a: None)
    f.read_again(manifest, None)
    assert tables["RAW.S.PLAN"]["columns"]["MONTH"] == month and tables["RAW.S.ACTUAL"]["columns"]["MONTH"] == month


def test_bare_columns_next_to_relations_that_list_theirs_belong_to_the_one_that_does_not():
    tree = parse("""
        with dates as (select d.date, v.server_id, v.first_version_date from x d join y v on 1 = 1),
        active as (select date, server_id, count(*) as daily_active_users from z group by 1, 2)
        select d.date, d.server_id, count(distinct coalesce(events.playbook_id, events.playbookid)) as playbooks,
               count(distinct case when event = 'playbook' and action = 'create' then events.id end) as created,
               count(distinct case when coalesce(currentstatus, current_status) = 'Reported' then 1 end) as reported,
               max(daily_active_users) as dau
        from dates d
        left join "ANALYTICS".events.incident_response_events events on d.server_id = coalesce(events.user_id, events.anonymous_id)
        left join active on active.date = d.date
        group by 1, 2""")
    f = fitter()
    ctes = {c.alias.upper(): c.this for c in tree.find_all(sqlglot.exp.CTE)}
    assert f.bare_columns_of(tree, ctes, "ANALYTICS.EVENTS.INCIDENT_RESPONSE_EVENTS") == ["EVENT", "ACTION", "CURRENTSTATUS", "CURRENT_STATUS"]
    assert f.bare_columns_of(tree, ctes, "ANALYTICS.EVENTS.OTHER") == []


def test_a_count_star_in_a_cte_does_not_hide_the_bare_columns_a_child_reads():
    child = parse("""
        with active as (select day, server_id, count(*) as n from z group by 1, 2)
        select active.day, count(distinct case when event = 'x' and action = 'create' then events.id end) as created
        from active left join "A".e.events events on events.server_id = active.server_id group by 1""")
    nodes = {"model.p.events": {"resource_type": "model", "relation_name": "A.E.EVENTS", "depends_on": {"nodes": []}},
             "model.p.child": {"resource_type": "model", "relation_name": "A.E.CHILD", "depends_on": {"nodes": ["model.p.events"]}}}
    f = fitter(nodes=nodes, trees={"model.p.child": child})
    f.sketch = lambda uid: ""
    assert {"EVENT", "ACTION", "ID", "SERVER_ID"} <= set(f.columns_children_read("model.p.events"))


def test_a_row_a_day_model_that_still_does_not_finish_gets_a_tenth_of_the_rows():
    tree = parse("""
        with firsts as (select user_id as server_id, min(ts) as first_seen from "RAW".p.events group by 1)
        select d.date, f.server_id, count(*) from analytics.util.dates d join firsts f on d.date >= f.first_seen group by 1, 2""")
    columns = {"USER_ID": {"gen": "dist", "type": "BIGINT", "p": [0, 1], "v": [1, 50]}, "TS": {"gen": "event_time"}}
    tables = {"RAW.P.EVENTS": {"columns": columns, "volume": {"rows_per_day": 1000}}}
    f = fitter(trees={"m": tree}, tables=tables, nodes={"m": {"name": "daily"}})
    f.sources_of, f.origins = lambda uid: ["RAW.P.EVENTS"], lambda uid, name: [name]
    assert not f.runaway("m", "Out of Memory Error: could not allocate block")  # a trial pass: volumes are not what it ran on
    f.project = object()  # a real build
    assert f.runaway("m", "Out of Memory Error: could not allocate block")
    assert tables["RAW.P.EVENTS"]["volume"]["rows_per_day"] == 100 and columns["USER_ID"]["v"] == [1, 50]
    assert f.runaway("m", "Out of Memory Error") and tables["RAW.P.EVENTS"]["volume"]["rows_per_day"] == 10
    assert f.runaway("m", "Out of Memory Error") and tables["RAW.P.EVENTS"]["volume"]["rows_per_day"] == 1  # down to a row a day
    assert not f.runaway("m", "Out of Memory Error")
    tables["RAW.P.EVENTS"]["volume"]["rows_per_day"] = 1000
    f.n_round = 3  # in a build round the failure reaches more than one lesson: the rows are cut once
    assert f.runaway("m", "Out of Memory Error") and not f.runaway("m", "Out of Memory Error")
    assert tables["RAW.P.EVENTS"]["volume"]["rows_per_day"] == 100


def test_a_test_that_returns_rows_not_naming_the_row_before_makes_the_table_a_log():
    fields = {"header.hash": {"gen": "template", "template": "hash_{hex}"}, "header.prev_hash": {"gen": "template", "template": "prev_hash_{hex}"}}
    tables = {"RAW.N.BLOCKS": {"columns": {"VALUE": {"gen": "object", "fields": fields}}}}
    f = fitter(tables=tables, by_rel={"A.SILVER.BLOCKS": "model.p.blocks"})
    places = _Places({("model.p.blocks", "BLOCK_HASH"): ("RAW.N.BLOCKS", "VALUE", "header.hash"),
                      ("model.p.blocks", "PREV_HASH"): ("RAW.N.BLOCKS", "VALUE", "header.prev_hash")})
    sql = """with silver_blocks as (
               select block_id, block_hash, prev_hash, lag(block_hash) over (order by block_timestamp asc, block_id asc) as prior_hash
               from a.silver.blocks where block_timestamp::date < current_date)
             select * from silver_blocks where prior_hash <> prev_hash"""
    assert f.learn_from_singular({"name": "block_gaps"}, places, sql)
    assert fields["header.prev_hash"] == {"gen": "previous", "of": "header.hash"} and tables["RAW.N.BLOCKS"]["log"] is True
    assert not f.learn_from_singular({"name": "block_gaps"}, places, sql)


def test_the_column_union_relations_writes_is_never_given_to_a_source():
    f = fitter(tables={"RAW.P.EVENTS": {"columns": {}}})
    f.emu = type("E", (), {"duck": type("D", (), {"execute": staticmethod(lambda *a: None)})()})()
    assert not f.add_column("RAW.P.EVENTS", "_DBT_SOURCE_RELATION") and not f.add_column("RAW.P.EVENTS", "_DBT_SOURCE_RELATION2")
    assert f.add_column("RAW.P.EVENTS", "RECEIVED_AT") and set(f.tables["RAW.P.EVENTS"]["columns"]) == {"RECEIVED_AT"}


def test_a_shared_value_read_as_a_date_becomes_days_in_every_table_that_shares_it():
    tables = {"RAW.G.BUDGET": {"columns": {"MONTH": {"gen": "template", "template": "month_{n}"}}},
              "RAW.G.ACTUALS": {"columns": {"MONTH": {"gen": "pool", "pool": "month", "size": 600}, "TOTAL": {"gen": "template", "template": "total_{hex}"}}}}
    f = fitter(tables=tables)
    f.sources_of, f.origins = lambda uid: ["RAW.G.ACTUALS"], lambda uid, name, strict=False: [name]
    assert f.retype_column("model.p.m", "MONTH", "DATE")
    assert tables["RAW.G.BUDGET"]["columns"]["MONTH"] == tables["RAW.G.ACTUALS"]["columns"]["MONTH"]
    assert tables["RAW.G.ACTUALS"]["columns"]["MONTH"]["type"] == "DATE" and tables["RAW.G.ACTUALS"]["columns"]["MONTH"]["every_days"] == 1
    assert tables["RAW.G.ACTUALS"]["columns"]["TOTAL"]["gen"] == "template"
    assert not f.retype_column("model.p.m", "MONTH", "DATE")


def test_a_time_of_day_is_not_retyped_to_a_date():
    columns = {"LOGTIME": {"gen": "time_offset", "format": "%H:%M:%S", "p": [0, 0.5, 1], "seconds": [0, 86400, 604800]},
               "LOGDAY": {"gen": "template", "template": "logday_{hex}"}}
    f = fitter(tables={"RAW.D.LOG": {"columns": columns}})
    f.sources_of, f.origins = lambda uid: ["RAW.D.LOG"], lambda uid, name, strict=False: [name]
    f.bounds = {}
    assert not f.retype_column("model.p.m", "LOGTIME", "DATE") and columns["LOGTIME"]["format"] == "%H:%M:%S"
    assert f.retype_column("model.p.m", "LOGDAY", "DATE") and columns["LOGDAY"]["type"] == "DATE"


def test_text_written_into_a_column_declared_a_document_makes_it_text():
    f = fitter(existing={"A.BLP.FACT": {"columns": {"ID": "JSON", "CUSTOMER_ID": "JSON"}, "as": "table"}},
               nodes={"m": {"name": "fact", "relation_name": '"A".blp.fact'}})
    f.create_existing = lambda fq: None
    message = 'Conversion Error: Malformed JSON at byte 0 of input: unexpected character.  Input: "cws-customer_27fe" when casting from source column CUSTOMER_ID'
    assert f.text_into_a_document("m", message)
    assert f.existing["A.BLP.FACT"]["columns"] == {"ID": "JSON", "CUSTOMER_ID": "VARCHAR"}
    assert not f.text_into_a_document("m", message)
    assert not f.text_into_a_document("m", "Conversion Error: Could not convert string 'x' to INT64")


def test_columns_a_query_uses_as_numbers():
    from fauxflake.fit import _numeric_columns

    tree = parse("""select max(name) as n, sum(posts) as p, coalesce(teams, 0) as t, greatest(a, b) as g, x::float as x,
                    case when active_users > 10 then 'big' end as size, round(datediff('day', started, ended) / 30, 0) as term,
                    price * quantity as total, ended - 1 as day_before
                    from t where kind = 'x' and bots >= 1""")
    assert _numeric_columns(tree) == {"POSTS", "TEAMS", "X", "ACTIVE_USERS", "BOTS", "PRICE", "QUANTITY"}  # not the dates
    tree = parse("select max(coalesce(r.channels - r.channels_deleted, s.channels - s.channels_deleted)) as c, ended - started as d from t")
    assert _numeric_columns(tree) == set()
    assert _numeric_columns(tree, ("channels_deleted",)) == {"CHANNELS", "CHANNELS_DELETED"}


def test_an_address_the_model_also_splits_by_a_slash_is_a_network():
    tree = parse("select cast(split_part(network, '/', 2) as int) as size, parse_ip(network, 'INET'):ipv4_range_start as s from ranges")
    tables = {"RAW.G.RANGES": {"columns": {"NETWORK": {"gen": "template", "template": "network_{hex}"}}}}
    f = fitter(trees={"m": tree}, tables=tables)
    f.sources_of, f.origins = (lambda uid: ["RAW.G.RANGES"]), (lambda uid, name, depth=0, strict=False: [name])
    assert f.parsed_as_ip("m")
    assert tables["RAW.G.RANGES"]["columns"]["NETWORK"] == {"gen": "ip", "cidr": True}


def test_an_accepted_range_test_brings_a_number_inside_its_range():
    from fauxflake.fit import _within_range

    score = {"gen": "dist", "type": "BIGINT", "p": [0.0, 0.25, 0.5, 0.75, 1.0], "v": [6, 7, 8, 9, 19]}
    assert _within_range(score, 0, 10) and score["v"] == [6, 7, 8, 9, 10]
    assert not _within_range(score, 0, 10)
    days = {"gen": "dist", "type": "BIGINT", "p": [0, 1], "v": [-500, -1]}
    assert _within_range(days, "0", None) and days["v"] == [0, 100]
    assert not _within_range({"gen": "time_offset", "p": [0, 1], "seconds": [0, 9]}, "current_date", None)


def test_a_time_by_name_that_the_model_casts_to_a_number_is_a_number():
    tree = parse("select payload:fields.fabrication_time::number as t, wait_time::int as w, payload:time::timestamp as at from stats")
    time = {"gen": "time_offset", "p": [0, 0.5, 1], "seconds": [0, 86400, 604800]}
    tables = {"RAW.E.STATS": {"columns": {"WAIT_TIME": dict(time), "PAYLOAD": {"gen": "object", "fields": {
        "fields.fabrication_time": dict(time), "time": dict(time)}}}}}
    f = fitter(trees={"m": tree}, tables=tables)
    f.sources_of = lambda uid: ["RAW.E.STATS"]
    assert f.a_time_read_as_a_number("m")
    columns = tables["RAW.E.STATS"]["columns"]
    assert columns["WAIT_TIME"]["gen"] == "dist" and columns["PAYLOAD"]["fields"]["fields.fabrication_time"]["gen"] == "dist"
    assert columns["PAYLOAD"]["fields"]["time"] == time


def test_a_piece_of_a_document_value_read_as_a_number_shapes_that_value():
    tree = parse("""select row['version']::varchar as full_version, split_part(full_version, '.', 1) as major_version,
                           split_part(full_version, '.', 2) as minor_version from releases""")
    tables = {"RAW.Y.RELEASES": {"columns": {"JSONTEXT": {"gen": "object", "fields": {
        "[].version": {"gen": "template", "template": "version_{hex}"}}}}}}
    f = fitter(trees={"m": tree}, tables=tables)
    f.sources_of, f._ancestors = (lambda uid: ["RAW.Y.RELEASES"]), (lambda uid: set())
    assert f.split_number("m", "MINOR_VERSION")
    assert tables["RAW.Y.RELEASES"]["columns"]["JSONTEXT"]["fields"]["[].version"]["template"] == "{n}.{n}.{n}"
    f.split_number("m", "MAJOR_VERSION")  # fewer pieces: nothing is taken back
    assert tables["RAW.Y.RELEASES"]["columns"]["JSONTEXT"]["fields"]["[].version"]["template"] == "{n}.{n}.{n}"


def test_pieces_read_as_numbers_through_a_cleaned_alias_keep_the_shapes_the_text_has():
    tree = parse("""select regexp_replace(nullif(p.version, ''), '[^0-9.]+') as cleaned_version, iff(p.version ilike '%-pre', true, false) as pre,
                           split_part(cleaned_version, '.', 1)::number as major_version, split_part(cleaned_version, '.', 2)::number as minor_version
                    from pings p""")
    tables = {"RAW.V.PINGS": {"columns": {"VERSION": {"gen": "template", "templates": ["{hex}-pre", "version_{hex}"]}}}}
    f = fitter(trees={"m": tree}, tables=tables)
    f.sources_of, f.origins, f._ancestors = (lambda uid: ["RAW.V.PINGS"]), (lambda uid, name, depth=0, strict=False: [name]), (lambda uid: set())
    assert f.split_numbers("m")
    assert tables["RAW.V.PINGS"]["columns"]["VERSION"] == {"gen": "template", "templates": ["{n}.{n}", "{n}.{n}-pre"]}
    assert not f.split_numbers("m")


def test_pivoted_values_add_up_over_rounds():
    """Once the data holds a pivoted value, the compiled pivot selects it and only the others are left to name: the
    lesson keeps what it learned before, or every round trades one half of the values for the other."""
    raw = "with p as (select id, {{ dbt_utils.pivot('stage', dbt_utils.get_column_values(ref('stages'), 'stage')) }} from x) select p.screen, p.offer from p"
    first = parse('with p as (select id, 1 as "made_up_0123456789ab" from x) select p.screen, p.offer from p')
    later = parse("with p as (select id, 1 as screen from x) select p.screen, p.offer from p")  # `screen` is in the data now
    tables = {"RAW.T.STAGES": {"columns": {"STAGE": {"gen": "template", "template": "stage_{hex}"}}}}
    f = fitter(trees={"m": first}, sql_of={"m": "x"}, nodes={"m": {"raw_code": raw}}, tables=tables)
    f.sources_of = lambda uid: ["RAW.T.STAGES"]
    f.origins = lambda uid, column, **k: ["STAGE"]
    message = 'Binder Error: Values list "P" does not have a column named "SCREEN"'
    assert f.pivot_values("m", message)
    assert set(tables["RAW.T.STAGES"]["columns"]["STAGE"]["values"]) == {"screen", "offer"}
    f.trees["m"] = later
    assert not f.pivot_values("m", message.replace("SCREEN", "OFFER")) or \
        set(tables["RAW.T.STAGES"]["columns"]["STAGE"]["values"]) == {"screen", "offer"}
    tables["RAW.T.STAGES"]["columns"]["STAGE"] = {"gen": "categorical", "values": {"screen": 1.0}}
    assert f.pivot_values("m", message.replace("SCREEN", "OFFER"))
    assert set(tables["RAW.T.STAGES"]["columns"]["STAGE"]["values"]) == {"screen", "offer"}


def test_a_pivoted_value_named_in_snowflakes_words_without_its_relation_is_learned():
    # GitLab's greenhouse_stage_intermediate: `invalid identifier 'SCREEN'`, of `stages_pivoted.screen`
    raw = "with p as (select id, {{ dbt_utils.pivot('stage', dbt_utils.get_column_values(ref('stages'), 'stage')) }} from x) select p.screen from p"
    tables = {"RAW.T.STAGES": {"columns": {"STAGE": {"gen": "categorical", "values": {"name_1": 0.5, "name_2": 0.5}}}}}
    f = fitter(trees={"m": parse('with p as (select id, max(1) as name_1 from x) select p.screen from p')}, sql_of={"m": "x"},
               nodes={"m": {"raw_code": raw}}, tables=tables)
    f.sources_of = lambda uid: ["RAW.T.STAGES"]
    f.origins = lambda uid, column, **k: ["STAGE"]
    assert f.pivot_values("m", "SQL compilation error: error line 9 at position 4\ninvalid identifier 'SCREEN'")
    assert set(tables["RAW.T.STAGES"]["columns"]["STAGE"]["values"]) == {"name_1", "name_2", "screen"}

def test_numbers_are_followed_back_through_the_models_before():
    """One made-up value fails as a number; every source column the models use as numbers is learned with it."""
    stage = parse("select id, amount__c as amount, probability, stage_name as stage, closed_on, owner_id, "
                  "coalesce(arr__c, 0) as arr, discount__c as discount from RAW.CRM.OPPS")
    mart = parse("select stage, sum(amount) as amount, sum(amount * probability) as weighted, max(arr) as arr, "
                 "sum(iff(stage = 'won', discount, 0)) as won_discount, datediff(day, closed_on, current_date) as age, "
                 "count(distinct owner_id) as owners from stg group by 1, closed_on")
    template = lambda name: {"gen": "template", "template": f"{name.lower()}_{{hex}}"}  # noqa: E731
    columns = {name: template(name) for name in ("ID", "AMOUNT__C", "PROBABILITY", "STAGE_NAME", "CLOSED_ON", "OWNER_ID", "ARR__C", "DISCOUNT__C")}
    f = fitter(trees={"model.p.mart": mart, "model.p.stg": stage}, tables={"RAW.CRM.OPPS": {"columns": columns}})
    f._ancestors = lambda uid: {"model.p.stg"}
    f.sources_of = lambda uid: ["RAW.CRM.OPPS"]
    assert f.numbers_upstream("model.p.mart")
    numbers = {name for name, gen in columns.items() if gen.get("gen") != "template"}
    assert numbers == {"AMOUNT__C", "PROBABILITY", "ARR__C", "DISCOUNT__C"}  # not the stage, the date or the ids


def test_a_reference_lost_without_a_lesson_about_it_is_put_back_once():
    link = {"gen": "fk", "ref": "RAW.Z.CHARGES", "skew": 1.5}
    tables = {"RAW.Z.CHARGES": {"columns": {"ID": {"gen": "sequence"}}},
              "RAW.Z.ITEMS": {"columns": {"ID": {"gen": "sequence"}, "CHARGEID": {"gen": "template", "template": "chargeid_{hex}"},
                                          "NOTE": {"gen": "template", "template": "note_{hex}"}}}}
    f = fitter(tables=tables, links={("RAW.Z.ITEMS", "CHARGEID"): link})
    f.repair()
    assert tables["RAW.Z.ITEMS"]["columns"]["CHARGEID"] == link and "RAW.Z.ITEMS" in f.retyped
    # a lesson that turns it into something else again stands: no going back and forth
    tables["RAW.Z.ITEMS"]["columns"]["CHARGEID"] = {"gen": "template", "template": "chargeid_{hex}"}
    f.repair()
    assert tables["RAW.Z.ITEMS"]["columns"]["CHARGEID"]["gen"] == "template"


def test_entries_written_into_a_document_have_the_fields_the_reading_knows():
    from fauxflake.fit import _entry

    fields = {"[].key_path": {"gen": "template", "template": "key_path_{hex}"},
              "[].time_frame": {"gen": "categorical", "values": {"28d": 0.4, "7d": 0.4, "all": 0.2}},
              "[].description": {"gen": "template", "template": "description_{hex}"},
              "[].tags": {"gen": "template", "template": "tags_{hex}"}, "[].tags[]": {"gen": "template", "template": "tags_{hex}"},
              "[].options.event": {"gen": "template", "template": "event_{hex}"}}
    entries = [_entry({"key_path": f"counts.metric_{i}", "is_gmau": True}, fields, i) for i in range(40)]
    assert {e["time_frame"] for e in entries} == {"28d", "7d", "all"}
    assert entries[0]["key_path"] == "counts.metric_0" and entries[0]["description"].startswith("description_")
    assert entries[0]["tags"][0].startswith("tags_") and entries[0]["options"]["event"].startswith("event_")


def test_entries_written_before_a_field_was_known_to_hold_json_are_written_again():
    # GitLab's usage_ping_metrics: `PARSE_JSON(data_by_row['events'])` of an entry written while `events` was text
    import json

    from fauxflake.fit import _entry

    shape = {"[]": {"gen": "dist", "p": [0, 1], "v": [1, 9]}, "[].key_path": {"gen": "template", "template": "key_path_{hex}"},
             "[].events": {"gen": "template", "template": "events_{hex}"},
             "[].events~json[].name": {"gen": "template", "template": "name_{hex}"},
             "[].options.events~json[]": {"gen": "template", "template": "events_{hex}"}}
    held = [{"key_path": "counts.a", "events": "events_847b5431"}, {"key_path": "counts.b", "events": "events_0000beef"}]
    tables = {"RAW.YAML.METRICS": {"columns": {"JSONTEXT": {"gen": "constant", "value": json.dumps(held), "of": shape}}}}
    f = fitter(tables=tables)
    f.sources_of = lambda uid: ["RAW.YAML.METRICS"]
    assert f.made_up_text_in_a_written_document("model.p.m", 'Error parsing JSON: unknown keyword "events_847b5431", pos 16')
    entries = json.loads(tables["RAW.YAML.METRICS"]["columns"]["JSONTEXT"]["value"])
    assert [e["key_path"] for e in entries] == ["counts.a", "counts.b"]
    assert json.loads(entries[0]["events"])[0]["name"].startswith("name_")
    assert json.loads(entries[1]["options"]["events"])[0].startswith("events_")
    assert not f.made_up_text_in_a_written_document("model.p.m", 'Error parsing JSON: unknown keyword "events_847b5431", pos 16')
    assert _entry({}, shape, 0)["events"] == entries[0]["events"]  # (as a new entry is written)


def test_an_empty_join_gives_the_made_up_side_the_values_of_the_other():
    from fauxflake.why import Finding

    tables = {"RAW.S.TARGETS": {"columns": {"MONTH": {"gen": "template", "template": "month_{hex}"},
                                            "KPI": {"gen": "template", "template": "kpi_{hex}"}}}}
    f = fitter(tables=tables, nodes={"m": {"name": "targets_by_month"}})
    f.sources_of, f.origins = (lambda uid: ["RAW.S.TARGETS"]), (lambda uid, name, depth=0, strict=False: [name])
    finding = Finding("final", "join", "INNER JOIN months ON LOWER(targets.month) = LOWER(months.fiscal_month_name)", sides=[
        ("LOWER(targets.month)", "targets.month", ["month_0a1b2c3d4e5f", "month_1a1b2c3d4e5f"]),
        ("LOWER(months.fiscal_month_name)", "months.fiscal_month_name", ["FY23-Jun", "FY23-Jul", "FY24-Jan"])])
    assert f.learn_from_empty("m", finding)
    assert set(tables["RAW.S.TARGETS"]["columns"]["MONTH"]["values"]) == {"FY23-Jun", "FY23-Jul", "FY24-Jan"}
    assert tables["RAW.S.TARGETS"]["columns"]["KPI"]["gen"] == "template" and "RAW.S.TARGETS" in f.retyped
    # sides the condition reshapes differently would not meet whatever the column held
    tables["RAW.S.TARGETS"]["columns"]["MONTH"] = {"gen": "template", "template": "month_{hex}"}
    finding.sides[0] = ("LEFT(targets.month, 3)", "targets.month", ["mon"])
    assert not f.learn_from_empty("m", finding)


def test_an_empty_filter_on_made_up_text_gets_the_values_it_names():
    from fauxflake.why import Finding

    tables = {"RAW.S.RUNS": {"columns": {"STATUS": {"gen": "template", "template": "status_{hex}"},
                                         "ID": {"gen": "sequence"}}}}
    f = fitter(tables=tables, nodes={"m": {"name": "passed_runs"}})
    f.sources_of, f.origins = (lambda uid: ["RAW.S.RUNS"]), (lambda uid, name, depth=0, strict=False: [name])
    assert f.learn_from_empty("m", Finding("final", "where", "LOWER(status) IN ('pass', 'warn') AND id = '7'"))
    assert tables["RAW.S.RUNS"]["columns"]["STATUS"] == {"gen": "template", "templates": ["pass", "warn", "status_{hex}"]}
    assert tables["RAW.S.RUNS"]["columns"]["ID"] == {"gen": "sequence"}


def test_flags_are_followed_back_through_the_models_before():
    """One made-up value fails as a boolean; every source column the models cast to one is learned with it."""
    stage = parse("select server_id, enable_testing as testing, enable_gitlab, coalesce(enable_sso, 'false') as sso, version, "
                  "max(plugins_on) as plugins from RAW.MM.CONFIG group by 1, 2, 3, 4, 5")
    mart = parse("select server_id, testing::boolean as testing, cast(enable_gitlab as boolean) as gitlab, sso::boolean as sso, "
                 "plugins::boolean as plugins, version from stg")
    template = lambda name: {"gen": "template", "template": f"{name.lower()}_{{hex}}"}  # noqa: E731
    columns = {name: template(name) for name in ("SERVER_ID", "ENABLE_TESTING", "ENABLE_GITLAB", "ENABLE_SSO", "VERSION", "PLUGINS_ON")}
    f = fitter(trees={"model.p.mart": mart, "model.p.stg": stage}, tables={"RAW.MM.CONFIG": {"columns": columns}})
    f._ancestors = lambda uid: {"model.p.stg"}
    f.sources_of = lambda uid: ["RAW.MM.CONFIG"]
    assert f.flags_upstream("model.p.mart")
    flags = {name for name, gen in columns.items() if gen.get("type") == "BOOLEAN"}
    assert flags == {"ENABLE_TESTING", "ENABLE_GITLAB", "ENABLE_SSO", "PLUGINS_ON"}  # not the id or the version


def test_a_unique_reference_stays_a_reference():
    class Reading:
        @staticmethod
        def place(node, column):
            return ("RAW.Z.ITEMS", "CHARGEID", "")

    tables = {"RAW.Z.CHARGES": {"columns": {"ID": {"gen": "sequence"}}},
              "RAW.Z.ITEMS": {"columns": {"ID": {"gen": "sequence"}, "CHARGEID": {"gen": "fk", "ref": "RAW.Z.CHARGES", "skew": 1.5}}}}
    f = fitter(tables=tables)
    test = {"name": "unique_items_charge_id", "attached_node": "model.p.items", "column_name": "charge_id",
            "test_metadata": {"name": "unique", "kwargs": {"column_name": "charge_id"}}}
    assert f.learn_from_test(test, Reading)
    assert tables["RAW.Z.ITEMS"]["columns"]["CHARGEID"] == {"gen": "fk", "ref": "RAW.Z.CHARGES", "skew": 1.5, "per_parent": 1}


def test_a_pivot_upstream_is_found_through_the_models_a_node_reads():
    columns = {"FEATURE_NAME": {"gen": "template", "template": "feature_name_{hex}"}}
    nodes = {"m.spine": {"name": "spine", "raw_code": "select * from {{ ref('wide') }}", "depends_on": {"nodes": ["m.wide"]}},
             "m.wide": {"name": "wide", "depends_on": {"nodes": []}, "raw_code":
                        "{% set values = dbt_utils.get_column_values(ref('events'), 'feature_name') %} select 1"}}
    f = fitter(nodes=nodes, tables={"RAW.P.EVENTS": {"columns": columns}})
    f.sources_of, f.origins = lambda uid: ["RAW.P.EVENTS"], lambda uid, name: [name]
    assert not f.few_values("m.spine")  # nothing pivoted in the model whose statement grew too long
    assert f._ancestors("m.spine") == {"m.wide"} and f.few_values("m.wide")
    assert columns["FEATURE_NAME"]["gen"] == "categorical" and len(columns["FEATURE_NAME"]["values"]) == 6


def test_a_unique_column_keeps_the_values_it_shares_with_a_seed():
    values = {"gen": "categorical", "values": {"u85ky7x": 0.5, "qe3n8xc": 0.5}}
    tables = {"RAW.T.SERVER": {"columns": {"ID": {"gen": "hash_id"}, "INSTALLATION_ID": values}}}
    f = fitter(tables=tables)
    test = {"name": "unique_server_installation_id", "attached_node": "model.p.server", "column_name": "installation_id",
            "test_metadata": {"name": "unique", "kwargs": {}}, "depends_on": {"nodes": ["model.p.server"]}}
    places = _Places({("model.p.server", "INSTALLATION_ID"): ("RAW.T.SERVER", "INSTALLATION_ID", "")})
    assert f.learn_from_test(test, places)
    assert tables["RAW.T.SERVER"]["columns"]["INSTALLATION_ID"] == {
        "gen": "template", "template": "installation_id_{hex}", "named": ["u85ky7x", "qe3n8xc"]}
    assert not f.learn_from_test(test, places)


def test_a_comparison_of_two_systems_is_tried_as_one_taking_over_from_the_other():
    time = {"AT": {"gen": "event_time"}}
    tables = {"RAW.GA.EVENTS": {"columns": dict(time)}, "RAW.SNOWPLOW.EVENTS": {"columns": dict(time)},
              "RAW.X.PLANS": {"columns": {"NAME": {"gen": "template", "template": "name_{hex}"}}}}
    behind = {"model.p.stg_ga": ["RAW.GA.EVENTS", "RAW.X.PLANS"], "model.p.blended": ["RAW.GA.EVENTS", "RAW.SNOWPLOW.EVENTS"]}
    f = fitter(tables=tables, spec={"history": 60}, n_round=3, failing_now={"assert_counts"})
    f.sources_of = lambda uid: behind[uid]
    node = {"name": "assert_counts", "depends_on": {"nodes": ["model.p.stg_ga", "model.p.blended"]}}
    sql = "select 1 from a.ci.blended b left join a.ci.stg_ga g on b.k = g.k where g.n > b.n"
    assert f.learn_from_singular(node, None, sql)
    assert tables["RAW.GA.EVENTS"]["until_day"] == 30 and tables["RAW.SNOWPLOW.EVENTS"]["from_day"] == 30
    assert "from_day" not in tables["RAW.X.PLANS"] and "until_day" not in tables["RAW.X.PLANS"]  # (it holds no times)
    # another test that passed before and fails in the round after: what was tried is taken back, for good
    f.n_round = 4
    assert f.trial_blamed("recent_ga_events") and "until_day" not in tables["RAW.GA.EVENTS"]
    assert not f.learn_from_singular(node, None, sql)

    # the test still fails with the first order: the other one is tried, then nothing is left to try
    f = fitter(tables=tables, spec={"history": 60}, n_round=3, failing_now={"assert_counts"})
    f.sources_of = lambda uid: behind[uid]
    assert f.learn_from_singular(node, None, sql) and f.learn_from_singular(node, None, sql)
    assert tables["RAW.SNOWPLOW.EVENTS"]["until_day"] == 30 and tables["RAW.GA.EVENTS"]["from_day"] == 30
    assert "from_day" not in tables["RAW.SNOWPLOW.EVENTS"] and "until_day" not in tables["RAW.GA.EVENTS"]
    assert not f.learn_from_singular(node, None, sql)
    assert all("from_day" not in t and "until_day" not in t for t in tables.values())

    # one takes over when a month begins: the month that begins nearest the middle of the history
    f = fitter(tables=tables, spec={"history": 60, "start": "2025-01-11"}, n_round=3, failing_now={"assert_counts"})
    f.sources_of = lambda uid: behind[uid]
    assert f.learn_from_singular(node, None, sql) and tables["RAW.GA.EVENTS"]["until_day"] == 21  # 2025-02-01


def test_a_key_that_repeats_because_a_join_meets_several_rows_makes_the_other_side_hold_one(monkeypatch):
    import sqlglot

    from fauxflake import why

    sql = {"model.p.dim_project": "select p.id, s.flag from a.ci.projects p left join a.ci.settings s on s.project_id = p.id",
           "model.p.prep_job": "with dim_project as (select * from a.ci.dim_project), jobs as (select * from a.ci.jobs) "
                               "select j.id as job_id, d.flag from jobs j left join dim_project d on j.project_id = d.id"}
    tables = {"RAW.T.SETTINGS": {"columns": {"ID": {"gen": "sequence"}, "PROJECT_ID": {"gen": "fk", "ref": "RAW.T.PROJECTS", "skew": 1.5}}},
              "RAW.T.PROJECTS": {"columns": {"ID": {"gen": "sequence"}}}}
    nodes = {uid: {"name": uid.split(".")[-1], "database": "A", "schema": "CI"} for uid in (*sql, "model.p.settings")}

    class Emu:
        class _fs:  # noqa: N801
            @staticmethod
            def connect(**_):
                return type("C", (), {"cursor": lambda self: None, "close": lambda self: None})()

    class Walk:
        def __init__(self, cursor, text, key):
            self.tree = sqlglot.parse_one(text, read="snowflake")
            self.ctes = list(self.tree.args["with_"].expressions) if self.tree.args.get("with_") else []

        def find(self):
            # the job model meets several rows of dim_project; dim_project meets several settings
            return why.Finding("the final select", "join", node=self.tree.args["joins"][0])

    monkeypatch.setattr(why, "Twice", Walk)
    f = fitter(tables=tables, sql_of=sql, nodes=nodes, emu=Emu(),
               by_rel={"A.CI.DIM_PROJECT": "model.p.dim_project", "A.CI.SETTINGS": "model.p.settings"})
    places = _Places({("model.p.settings", "PROJECT_ID"): ("RAW.T.SETTINGS", "PROJECT_ID", ""),
                      ("model.p.dim_project", "ID"): ("RAW.T.PROJECTS", "ID", "")})
    test = {"name": "unique_prep_job_job_id", "attached_node": "model.p.prep_job", "column_name": "job_id",
            "test_metadata": {"name": "unique", "kwargs": {}}, "depends_on": {"nodes": ["model.p.prep_job"]}}
    assert f.learn_from_twice(test, places)
    assert tables["RAW.T.SETTINGS"]["columns"]["PROJECT_ID"]["per_parent"] == 1  # one row of settings for a project
    assert "unique_prep_job_job_id" in f.learned[-1] and not f.learn_from_twice(test, places)
    # another test that leads to the same place is taken as taught too
    other = {**test, "name": "unique_dim_project_id", "attached_node": "model.p.dim_project", "column_name": "id"}
    assert f.learn_from_twice(other, places)


def test_a_failing_relationship_makes_a_reference_or_spares_the_rows_the_parent_model_leaves_out():
    tables = {"RAW.T.ACCOUNTS": {"columns": {"ID": {"gen": "hash_id"},
                                             "ISDELETED": {"gen": "categorical", "type": "BOOLEAN", "values": {True: 0.15, False: 0.85}}}},
              "RAW.T.REVIEWS": {"columns": {"ID": {"gen": "sequence"}, "ACCOUNT": {"gen": "template", "template": "account_{hex}"}}}}
    sql = {"model.p.accounts": "with s as (select id as account_id, isdeleted as is_deleted from raw.t.accounts) "
                               "select * from s where account_id is not null and is_deleted = false"}
    nodes = {"model.p.accounts": {"name": "accounts", "depends_on": {"nodes": []}}}
    f = fitter(tables=tables, sql_of=sql, nodes=nodes)
    places = _Places({("model.p.reviews", "ACCOUNT_ID"): ("RAW.T.REVIEWS", "ACCOUNT", ""),
                      ("model.p.accounts", "ACCOUNT_ID"): ("RAW.T.ACCOUNTS", "ID", ""),
                      ("model.p.accounts", "IS_DELETED"): ("RAW.T.ACCOUNTS", "ISDELETED", "")})
    test = {"name": "relationships_reviews_account", "attached_node": "model.p.reviews", "column_name": "account_id",
            "test_metadata": {"name": "relationships", "kwargs": {"to": "ref('accounts')", "field": "account_id"}},
            "depends_on": {"nodes": ["model.p.accounts", "model.p.reviews"]}}
    # first the column becomes a reference to what the other model is built from
    assert f.learn_from_test(test, places)
    assert tables["RAW.T.REVIEWS"]["columns"]["ACCOUNT"] == {"gen": "fk", "ref": "RAW.T.ACCOUNTS", "skew": 1.5}
    # it still fails: the model leaves deleted accounts out, and nothing refers to those from now on
    assert f.learn_from_test(test, places)
    assert tables["RAW.T.REVIEWS"]["columns"]["ACCOUNT"]["spares"] == "ISDELETED"
    assert tables["RAW.T.ACCOUNTS"]["columns"]["ISDELETED"]["every"] == 7 and tables["RAW.T.ACCOUNTS"]["columns"]["ISDELETED"]["marks"] is True
    assert not f.learn_from_test(test, places)


def test_numbers_beside_references_to_a_text_key_become_references_when_a_union_reads_them_as_numbers():
    ref = {"gen": "fk", "ref": "RAW.T.SERVER", "skew": 1.5, "length": 26}
    tables = {
        "RAW.T.SERVER": {"columns": {"USER_ID": {"gen": "hash_id", "named": ["93mykbogbjfrbbdqphx3zhze5c"], "length": 26}}},
        "RAW.T.ACTIVITY": {"columns": {"USER_ID": dict(ref)}},
        "RAW.T.CLICKS": {"columns": {"USER_ID": {"gen": "dist", "type": "BIGINT", "p": [0, 1], "v": [1, 1000]}}},
    }
    f = fitter(tables=tables)
    f.sources_of, f.origins = lambda uid: ["RAW.T.CLICKS", "RAW.T.ACTIVITY"], lambda uid, name, strict=False: [name]
    # `Could not convert string '4a8b...' to INT64 when casting from source column USER_ID`, in a UNION of the two
    assert f.retype_column("model.p.tracks", "USER_ID", "BIGINT")
    assert tables["RAW.T.ACTIVITY"]["columns"]["USER_ID"] == ref and tables["RAW.T.CLICKS"]["columns"]["USER_ID"] == ref
    assert "generated as a reference" in f.learned[-1]


def test_references_read_as_numbers_side_by_side_do_not_turn_each_other_back():
    ref = {"gen": "fk", "ref": "RAW.T.SERVER", "skew": 1.5, "length": 26}
    tables = {
        "RAW.T.SERVER": {"columns": {"USER_ID": {"gen": "hash_id", "named": ["93mykbogbjfrbbdqphx3zhze5c"], "length": 26}}},
        "RAW.T.BOARDS": {"columns": {"USER_ID": dict(ref)}},
        "RAW.T.BLOCKS": {"columns": {"USER_ID": dict(ref)}},
    }
    f = fitter(tables=tables)
    f.sources_of, f.origins = lambda uid: ["RAW.T.BLOCKS", "RAW.T.BOARDS"], lambda uid, name, strict=False: [name]
    # (the first was made a number of its own, and then the second, finding a number beside it, made it a reference
    # again: the same two lessons every round, and the failure never went away)
    assert f.retype_column("model.p.daily", "USER_ID", "BIGINT")
    assert {tables[t]["columns"]["USER_ID"]["gen"] for t in ("RAW.T.BOARDS", "RAW.T.BLOCKS")} == {"dist"}
    assert not f.retype_column("model.p.daily", "USER_ID", "BIGINT")  # learned once


def test_only_the_tables_the_spec_changed_and_those_that_refer_to_them_are_generated_again():
    class Spec:
        tables = {"RAW.T.A": 1, "RAW.T.B": 1, "RAW.T.C": 1}

    class Emu:
        class duck:  # noqa: N801
            @staticmethod
            def execute(_):
                return type("R", (), {"fetchall": lambda self: [("RAW", "T", "A"), ("RAW", "T", "B"), ("RAW", "T", "C")]})()

    tables = {"RAW.T.A": {"volume": {"rows_per_day": 10}, "columns": {"ID": {"gen": "sequence"}, "X": {"gen": "template", "template": "x_{hex}"},
                                                                         "F": {"gen": "categorical", "type": "BOOLEAN", "values": {True: 0.5, False: 0.5, None: 0.0}}}},
              "RAW.T.B": {"volume": {"rows_per_day": 10}, "columns": {"A_ID": {"gen": "fk", "ref": "RAW.T.A"}}},
              "RAW.T.C": {"volume": {"rows_per_day": 10}, "columns": {"N": {"gen": "sequence"}}}}
    f = fitter(tables=tables, spec={"seed": 1, "start": "2025-01-01", "tables": tables}, emu=Emu())
    assert f._changed_since_generated(Spec, 0.001, 60) is None  # the first time: everything
    assert f._changed_since_generated(Spec, 0.001, 60) == set()  # nothing changed: nothing
    tables["RAW.T.A"]["columns"]["X"] = {"gen": "categorical", "values": {"a": 1.0}}
    assert f._changed_since_generated(Spec, 0.001, 60) == {"RAW.T.A"}  # (what refers to it draws from its key, which is as it was)
    tables["RAW.T.A"]["columns"]["ID"] = {"gen": "hash_id"}
    assert f._changed_since_generated(Spec, 0.001, 60) == {"RAW.T.A", "RAW.T.B"}  # the table, and what refers to its key
    tables["RAW.T.C"]["volume"]["rows_per_day"] = 20
    assert f._changed_since_generated(Spec, 0.001, 60) is None  # how many rows a table has moves every table
    assert f._changed_since_generated(Spec, 0.01, 60) is None  # another scale


def test_a_lesson_about_a_column_keeps_the_rules_about_its_rows():
    rule = "HASH(({{USER_ID}})::VARCHAR) % 2 = 1"
    tables = {"RAW.T.SERVER": {"columns": {"USER_ID": {"gen": "hash_id"},
                                           "INSTALLATION": {"gen": "template", "template": "installation_{hex}", "null_unless": rule}}}}
    f = fitter(tables=tables)
    test = {"name": "unique_server_installation", "attached_node": "model.p.server", "column_name": "installation",
            "test_metadata": {"name": "unique", "kwargs": {}}, "depends_on": {"nodes": ["model.p.server"]}}
    places = _Places({("model.p.server", "INSTALLATION"): ("RAW.T.SERVER", "INSTALLATION", "")})
    tables["RAW.T.SERVER"]["columns"]["INSTALLATION"]["gen"] = "categorical"
    tables["RAW.T.SERVER"]["columns"]["INSTALLATION"]["values"] = {"a": 0.5, "b": 0.5}
    tables["RAW.T.SERVER"]["columns"]["INSTALLATION"].pop("template")
    assert f.learn_from_test(test, places)
    assert tables["RAW.T.SERVER"]["columns"]["INSTALLATION"]["null_unless"] == rule


def test_text_given_to_date_trunc_makes_every_such_column_a_time_at_once():
    f = fitter(trees={"m": parse("select date_trunc('hour', received_at) h, extract(day from (sent_at)), last_day(d.due), "
                                 "date_trunc('day', received_at) from t join d on true")})
    asked = []
    f.retype_column = lambda uid, name, hint, *a, **k: asked.append((uid, name, hint)) or True
    assert f._learn("m", "002016 (22000): SQL compilation error: Function DATE_TRUNC does not support VARCHAR argument type")
    assert sorted(asked) == [("m", "DUE", "TIMESTAMP"), ("m", "RECEIVED_AT", "TIMESTAMP"), ("m", "SENT_AT", "TIMESTAMP")]


def test_made_up_text_a_model_parses_as_json_becomes_documents():
    f = fitter(sql_of={"m": "select count_if(array_size(feature_skus) > 0) from stg"})
    asked = []
    f.retype_column = lambda uid, name, hint, *a, **k: asked.append((name, hint, k)) or True
    assert f._learn("m", '100069 (22P02): Error parsing JSON: unknown keyword "context_feature_skus_c249c3fdd2c9", pos 34')
    assert asked == [("CONTEXT_FEATURE_SKUS", "ARRAY", {"direct": True, "made_up": True})]
    f.sql_of = {"m": "select parse_json(payload):kind from t"}
    asked.clear()
    assert f._learn("m", 'Error parsing JSON: unknown keyword "payload_0123456789ab", pos 1')
    assert asked[0][:2] == ("PAYLOAD", "VARIANT")


def test_a_hash_beside_made_up_numbers_in_stacked_tables_makes_them_all_hashes():
    # Mattermost's base_mattermost2__tracks: union_relations casts ID to the first table's NUMBER; SERVER's ids are hashes
    f = fitter(nodes={"model.p.agg": {"relation_name": "ANALYTICS.CI.AGG"}, "model.p.tracks": {"relation_name": "ANALYTICS.CI.TRACKS"}},
               tables={"RAW.M.A": {"columns": {"ID": {"gen": "dist", "type": "BIGINT", "p": [0, 1], "v": [1, 1000]}}},
                       "RAW.M.B": {"columns": {"ID": {"gen": "sequence"}}},
                       "RAW.M.SERVER": {"columns": {"ID": {"gen": "hash_id"}}}})
    f.unions = {"ANALYTICS.CI.TRACKS": ["RAW.M.A", "RAW.M.B", "RAW.M.SERVER"]}
    f._ancestors = lambda uid: {"model.p.tracks"}
    assert f._learn("model.p.agg", "Conversion Error: Could not convert string '56854494788f30d5fef7149e03d2ab6c' to INT64 "
                                   "when casting from source column x")
    assert all(f.tables[t]["columns"]["ID"] == {"gen": "hash_id"} for t in ("RAW.M.A", "RAW.M.B", "RAW.M.SERVER"))


def test_a_quoted_name_in_mixed_case_renames_the_column_it_was_generated_as():
    # GitLab's sheetload models: `select * from source` then `"Date_Added"::date`; the static read gave DATE_ADDED
    tree = parse("""with source as (select * from "RAW".sheetload.abm)
        select "Date_Added"::date as added_date, "Site Luid" as site, "Account_ID" as account_id from source""")
    tables = {"RAW.SHEETLOAD.ABM": {"columns": {"DATE_ADDED": {"gen": "time_offset", "type": "DATE"},
                                                "SITE LUID": {"gen": "template", "template": "site luid_{hex}"},
                                                "ACCOUNT_NAME": {"gen": "template", "follows": "DATE_ADDED"}}}}
    f = fitter(trees={"m": tree}, tables=tables, existing={}, pending={}, unions={})
    f.add_column = lambda table, col: tables[table]["columns"].setdefault(col, {}) is not None
    assert f.missing_column("m", "SQL compilation error: error line 2 at position 15\ninvalid identifier '\"Date_Added\"'")
    # the source's other columns the model quotes in their case are renamed with it, not one pass each
    assert f.learned[-1].startswith('RAW.SHEETLOAD.ABM.Site Luid: read as "Site Luid"')
    columns = tables["RAW.SHEETLOAD.ABM"]["columns"]
    assert list(columns) == ['"Date_Added"', '"Site Luid"', "ACCOUNT_NAME"]  # (in double quotes: the spec keeps the case)
    assert columns['"Date_Added"'] == {"gen": "time_offset", "type": "DATE"} and columns["ACCOUNT_NAME"]["follows"] == "Date_Added"
    # one the source lacks in any case is added in the case the model writes
    assert f.missing_column("m", "SQL compilation error: error line 2 at position 80\ninvalid identifier '\"Account_ID\"'")
    assert '"Account_ID"' in columns and "ACCOUNT_ID" not in columns
    # and a spec read back keeps those names in their case, the rest in upper case
    from fauxflake.spec import Spec

    spec = Spec.from_raw({"seed": 1, "start": "2025-01-01", "tables": {"RAW.SHEETLOAD.ABM": {
        "columns": {"ID": {"gen": "sequence"}, **columns}}}}, ".")
    assert list(spec.tables["RAW.SHEETLOAD.ABM"].columns) == ["ID", "Date_Added", "Site Luid", "ACCOUNT_NAME", "Account_ID"]


def test_a_column_added_to_a_time_as_an_amount_holds_epoch_numbers():
    # GitLab's customers_db_license_versions_source: Snowflake refuses a time as DATEADD's amount, naming no column
    tree = parse("""select dateadd('s', _uploaded_at, '1970-01-01')::timestamp as uploaded, dateadd(day, n::int, d) as later,
        dateadd(day, 1, created_at) as next_day from "RAW".c.versions""")
    f = fitter(trees={"m": tree})
    retyped = []
    f.retype_column = lambda uid, name, hint, *a, **k: retyped.append((name, hint)) or True
    assert f.time_added_as_an_amount("m", "SQL compilation error:\nInvalid argument types for function 'DATEADD'")
    assert sorted(retyped) == [("N", "EPOCH"), ("_UPLOADED_AT", "EPOCH")]
    assert not f.time_added_as_an_amount("m", "SQL compilation error:\nInvalid argument types for function 'CONVERT_TIMEZONE'")


def test_a_refused_number_conversion_names_its_column_also_in_a_cast():
    from fauxflake.fit import _REFUSED_TYPE

    for message, col, fn in [("invalid type [CAST(\"_UPDATED_AT\" AS DECIMAL(38, 0))] for parameter 'TO_NUMBER'", '"_UPDATED_AT"', "TO_NUMBER"),
                             ("invalid type [CAST(_UPDATED_AT AS DOUBLE)] for parameter 'TO_DOUBLE'", "_UPDATED_AT", "TO_DOUBLE"),
                             ("invalid type [UPDATED] for parameter 'TO_NUMBER'", "UPDATED", "TO_NUMBER")]:
        m = _REFUSED_TYPE.search(message)
        assert (m.group("col"), m.group("fn")) == (col, fn)


def test_a_column_parsed_as_a_url_is_generated_as_web_addresses_with_the_parameters_read():
    # GitLab's dim_crm_touchpoint: PARSE_URL(bizible_landing_page_raw)['parameters']['utm_campaign']
    tree = parse("""select parse_url(page)['parameters']['utm_campaign']::varchar as campaign,
        parse_url(page)['parameters']['utm_medium']::varchar as medium, parse_url(page)['host']::varchar as host from "RAW".b.tp""")
    tables = {"RAW.B.TP": {"columns": {"PAGE": {"gen": "template", "template": "page_{hex}"}}}}
    f = fitter(trees={"m": tree}, tables=tables)
    f.sources_of, f.origins = (lambda uid: ["RAW.B.TP"]), (lambda uid, name, depth=0, strict=False: [name])
    assert not f.parsed_as_url("m", "Numeric value 'x' is not recognized")
    assert f.parsed_as_url("m", "100139 (22000): Error parsing URL: scheme not specified")
    assert tables["RAW.B.TP"]["columns"]["PAGE"] == {
        "gen": "template", "template": "https://www.example.com/page/{hex}?utm_campaign=utm_campaign_{hex}&utm_medium=utm_medium_{hex}"}
    assert not f.parsed_as_url("m", "100139 (22000): Error parsing URL: scheme not specified")  # (learned once)


def test_a_column_that_falls_back_to_a_hash_holds_text():
    # GitLab's fct_quote_item: COALESCE(rate_plan_charge.zqu_quote_rate_plan_charge_id, MD5(-1)) in a surrogate key
    tree = parse("""select md5(coalesce(c.charge_id, md5(-1)) || ifnull(c.product_id, md5(-1))) as k, coalesce(c.n, 0) as n
        from "RAW".q.charges c""")
    f = fitter(trees={"m": tree})
    retyped = []
    f.retype_column = lambda uid, name, hint, *a, **k: retyped.append((name, hint)) or True
    assert f.hash_beside_a_column_in_a_coalesce(
        "m", 'Conversion Error: Could not convert string "6bb61e3b7bce0931da574d19d1d82c88" to DECIMAL(38,5)')
    assert sorted(retyped) == [("CHARGE_ID", "TEXT"), ("PRODUCT_ID", "TEXT")]
    assert not f.hash_beside_a_column_in_a_coalesce("m", "Could not convert string 'abc' to DOUBLE")


def test_a_document_field_made_up_as_text_and_read_as_an_object_becomes_one():
    # GitLab's dim_ping_metric: FLATTEN(INPUT => OBJECT_KEYS(stage_json.value['groups'])) over stages[].groups
    tables = {"RAW.Y.STAGES": {"columns": {"JSONTEXT": {"gen": "object", "fields": {
        "stages[].groups": {"gen": "template", "template": "groups_{hex}"},
        "stages[].section": {"gen": "template", "template": "section_{hex}"},
        "other.groups": {"gen": "template", "template": "groups_{hex}"}, "other.groups.name": {"gen": "template", "template": "name_{hex}"}}}}}}
    f = fitter(tables=tables)
    f.sources_of = lambda uid: ["RAW.Y.STAGES"]
    assert f.made_up_text_read_as_a_document("m", '100071 (22000): Failed to cast variant value "groups_80272ae923bf" to OBJECT')
    fields = tables["RAW.Y.STAGES"]["columns"]["JSONTEXT"]["fields"]
    assert fields["stages[].groups"] == {"gen": "object", "fields": {}}
    assert fields["other.groups"]["gen"] == "template"  # (one with keys under it: they say what it holds)
    assert not f.made_up_text_read_as_a_document("m", '100071 (22000): Failed to cast variant value "groups_80272ae923bf" to OBJECT')


def test_a_document_field_made_up_as_text_and_also_parsed_as_json_becomes_an_object():
    # Flipside's silver__streamline_receipts: OBJECT_KEYS(execution_outcome:outcome:status:Failure), while another
    # model hands the same field to PARSE_JSON (`Failure~json`), which made it JSON text of the made-up value
    tables = {"RAW.N.RECEIPTS": {"columns": {"DATA": {"gen": "object", "fields": {
        "outcome.status.Failure": {"gen": "template", "template": "failure_{hex}", "optional": 0.95},
        "outcome.status.Failure~json": {"gen": "template", "template": "failure_{hex}"}}}}}}
    f = fitter(tables=tables)
    f.sources_of = lambda uid: ["RAW.N.RECEIPTS"]
    assert f.made_up_text_read_as_a_document("m", 'Failed to cast variant value "failure_f4473780d07f" to OBJECT')
    assert tables["RAW.N.RECEIPTS"]["columns"]["DATA"]["fields"] == {"outcome.status.Failure": {"gen": "object", "fields": {}, "optional": 0.95}}  # (as often left out)


class _Duck:
    def execute(self, *a):
        return self


def test_a_column_written_beside_a_star_of_a_model_is_taken_from_the_source_it_was_added_to():
    # GitLab's mart_available_to_renew_snapshot_model: d.date_actual as snapshot_date, base.* (base: a model that is a
    # `select *` of the snapshot source); a reader had asked for snapshot_date before the model built, so the fitter
    # added it to the source, and Snowflake refuses the column twice
    tree = parse("""with base as (select * from "PROD".prep.renew_base), dates as (select * from "PROD".common.dim_date)
        select dates.date_id as snapshot_id, dates.date_actual as snapshot_date, base.* from base join dates on true""")
    tables = {"LOAD.SNAPSHOTS.RENEW": {"columns": {"ARR": {"gen": "dist"}, "SNAPSHOT_DATE": {"gen": "time_offset"}}}}
    f = fitter(trees={"m": tree}, tables=tables, learned=["LOAD.SNAPSHOTS.RENEW.SNAPSHOT_DATE: read by a model, added."])
    f.passthrough = lambda fq: {"PROD.PREP.RENEW_BASE": "LOAD.SNAPSHOTS.RENEW"}.get(fq)
    f.emu = type("E", (), {"duck": _Duck()})()
    assert f.doubled_by_a_star("m", "002025 (42S21): SQL compilation error:\nduplicate column name 'SNAPSHOT_DATE'")
    assert list(tables["LOAD.SNAPSHOTS.RENEW"]["columns"]) == ["ARR"]
    # a column the source had of its own is left to it
    tables["LOAD.SNAPSHOTS.RENEW"]["columns"]["SNAPSHOT_ID"] = {"gen": "dist"}
    assert not f.doubled_by_a_star("m", "duplicate column name 'SNAPSHOT_ID'")



def test_a_column_written_beside_a_star_that_an_earlier_run_made_up_from_its_name_is_taken_out_too():
    # the same model on `fauxflake fit`: the column was added in an earlier run, so this run learned nothing of it
    from fauxflake.init import guess

    tree = parse("""with base as (select * from "PROD".prep.renew_base), dates as (select * from "PROD".common.dim_date)
        select dates.date_actual as snapshot_date, base.* from base join dates on true""")
    tables = {"LOAD.SNAPSHOTS.RENEW": {"columns": {"ARR": {"gen": "dist"}, "SNAPSHOT_DATE": guess("SNAPSHOT_DATE", None)}}}
    f = fitter(trees={"m": tree}, tables=tables)
    f.passthrough = lambda fq: {"PROD.PREP.RENEW_BASE": "LOAD.SNAPSHOTS.RENEW"}.get(fq)
    f.emu = type("E", (), {"duck": _Duck()})()
    assert f.doubled_by_a_star("m", "duplicate column name 'SNAPSHOT_DATE'")
    assert list(tables["LOAD.SNAPSHOTS.RENEW"]["columns"]) == ["ARR"]
    assert tables["LOAD.SNAPSHOTS.RENEW"]["not_columns"] == ["SNAPSHOT_DATE"]  # (so the next `fit` and `check` leave it out)
    f.add_column("LOAD.SNAPSHOTS.RENEW", "SNAPSHOT_DATE")  # (unless a model reads it of the table itself)
    assert "not_columns" not in tables["LOAD.SNAPSHOTS.RENEW"]


def test_a_source_column_a_macro_writes_out_beside_an_alias_of_its_name_is_taken_out_when_read_ambiguously():
    # GitLab's SCD sources: distinct_source lists the source's columns, then `min(dateadd(...)) as valid_from`; the
    # source had been given VALID_FROM, which the next CTE reads as an ambiguous name
    tree = parse("""with distinct_source as (select "ID", "VALID_FROM", min(dateadd('sec', _uploaded_at, '1970-01-01')) as valid_from
        from "LOAD".tap.members group by "ID", "VALID_FROM"), renamed as (select id as member_id, valid_from from distinct_source)
        select * from renamed""")
    tables = {"LOAD.TAP.MEMBERS": {"columns": {"ID": {"gen": "sequence"}, "VALID_FROM": {"gen": "template", "template": "valid_from_{hex}"}}}}
    f = fitter(trees={"m": tree}, tables=tables)
    f.emu = type("E", (), {"duck": _Duck()})()
    assert f.doubled_by_a_star("m", "002028 (42601): SQL compilation error: ambiguous column name 'VALID_FROM'")
    assert list(tables["LOAD.TAP.MEMBERS"]["columns"]) == ["ID"]


def test_sql_written_from_a_tables_columns_does_not_give_it_the_names_the_model_makes():
    # GitLab's SCD sources: the models after it read MEMBER_ID, which the model makes (`id::number as member_id`)
    f = fitter(tables={"RAW.T.MEMBERS": {"columns": {}}},
               sql_of={"m": 'select id::number as member_id, from "RAW".t.members group by'},
               nodes={"m": {"name": "m", "depends_on": {"macros": []}}})
    f.columns_children_read = lambda uid: ["MEMBER_ID", "ACCESS_LEVEL"]
    assert f.jinja_columns("m", "Parser Error: syntax error at or near 'from'")
    assert list(f.tables["RAW.T.MEMBERS"]["columns"]) == ["ACCESS_LEVEL"]

def test_the_numbers_a_model_divides_by_are_generated_above_zero():
    # GitLab's mart_collections_monthly: payment_applied / total_billed with sum(fct_invoice.amount) as total_billed
    tree = parse("""with billed as (select month, sum(invoice.amount) as total_billed from "RAW".z.invoice group by 1)
        select round((p.applied / billed.total_billed) * 100, 2) as pct from "RAW".z.payments p join billed using (month)""")
    shared = [0, 0, 10, 1000]
    tables = {"RAW.Z.INVOICE": {"columns": {"AMOUNT": {"gen": "dist", "p": [0, 0.3, 0.9, 1], "v": shared}}},
              "RAW.Z.PAYMENTS": {"columns": {"APPLIED": {"gen": "dist", "p": [0, 1], "v": shared}}}}
    f = fitter(trees={"m": tree}, tables=tables)
    f.sources_of, f.origins = (lambda uid: ["RAW.Z.INVOICE", "RAW.Z.PAYMENTS"]), (lambda uid, name, depth=0, strict=False: [name])
    assert f.divided_by_zero("m", "100051 (22012): Division by zero")
    assert tables["RAW.Z.INVOICE"]["columns"]["AMOUNT"]["v"] == [1, 1, 10, 1000]
    assert tables["RAW.Z.PAYMENTS"]["columns"]["APPLIED"]["v"] == [0, 0, 10, 1000]  # (divided, not dividing by: as it was)
    assert not f.divided_by_zero("m", "100051 (22012): Division by zero")


def test_a_document_field_made_up_as_text_and_parsed_as_json_holds_json_text():
    # GitLab's fct_performance_indicator_targets: FLATTEN(PARSE_JSON(pi_monthly_estimated_targets)) of a YAML file's field
    tables = {"RAW.Y.PI": {"columns": {"JSONTEXT": {"gen": "object", "fields": {
        "[].monthly_estimated_targets": {"gen": "template", "template": "monthly_estimated_targets_{hex}"},
        "[].name": {"gen": "template", "template": "name_{hex}"}}}}}}
    f = fitter(tables=tables, sql_of={"m": "select parse_json(pi_monthly_estimated_targets) from x"})
    f.sources_of = lambda uid: ["RAW.Y.PI"]
    f.retype_column = lambda *a, **k: False  # (no column of that name: a field)
    message = 'Error parsing JSON: unknown keyword "monthly_estimated_targets_9ac8e4564813", pos 39'
    assert f.made_up_text_parsed("m", message)
    fields = tables["RAW.Y.PI"]["columns"]["JSONTEXT"]["fields"]
    assert fields["[].monthly_estimated_targets~json"] == {"gen": "object", "fields": {}}
    assert not f.made_up_text_parsed("m", message)


def test_a_table_holds_a_name_in_one_case_only():
    # GitLab's comp_band_deviation_snapshots reads "Employee_ID"; another model reads employee_id unquoted
    from fauxflake.spec import Spec

    tables = {"RAW.S.BANDS": {"columns": {'"Employee_ID"': {"gen": "template", "template": "e_{hex}"}}}}
    f = fitter(tables=tables)
    f.emu = type("E", (), {"duck": type("D", (), {"execute": lambda self, *a: self})()})()
    assert not f.add_column("RAW.S.BANDS", "EMPLOYEE_ID")
    spec = Spec.from_raw({"seed": 1, "start": "2025-01-01", "tables": {"RAW.S.BANDS": {"columns": {
        "ID": {"gen": "sequence"}, "EMPLOYEE_ID": {"gen": "dist"}, '"Employee_ID"': {"gen": "template", "template": "e_{hex}"}}}}}, ".")
    assert list(spec.tables["RAW.S.BANDS"].columns) == ["ID", "Employee_ID"]


def test_a_quoted_name_read_through_a_model_that_passes_its_source_on_renames_the_sources_column():
    # GitLab's sheetload_hire_replan: `"Departments"` of a model that is `select *` of the sheet
    tree = parse('select "Departments" as department, "Size (bytes)" as size from "PREP".sheetload.hire_replan_source')
    tables = {"RAW.SHEETLOAD.HIRE_REPLAN": {"columns": {"DEPARTMENTS": {"gen": "template", "template": "departments_{hex}"},
                                                        "SIZE (BYTES)": {"gen": "template", "template": "size (bytes)_{hex}"}}}}
    f = fitter(trees={"m": tree}, tables=tables, existing={}, pending={}, unions={})
    f.passthrough = lambda fq: "RAW.SHEETLOAD.HIRE_REPLAN" if fq == "PREP.SHEETLOAD.HIRE_REPLAN_SOURCE" else None
    f._union_members = f._is_snapshot = f.lists_columns = lambda fq: False
    assert f.missing_column("m", "SQL compilation error: error line 1 at position 7\ninvalid identifier '\"Departments\"'")
    assert list(tables["RAW.SHEETLOAD.HIRE_REPLAN"]["columns"]) == ['"Departments"', '"Size (bytes)"']
    # and a name in double quotes may hold any character but a quote: one the source lacks is added
    tables["RAW.SHEETLOAD.HIRE_REPLAN"]["columns"] = {}
    assert f.missing_column("m", "SQL compilation error: error line 1 at position 40\ninvalid identifier '\"Size (bytes)\"'")
    assert '"Size (bytes)"' in tables["RAW.SHEETLOAD.HIRE_REPLAN"]["columns"]


def test_a_made_up_value_of_a_quoted_column_read_as_a_number_retypes_that_column():
    # GitLab's driveload_marketing_press_sov_source: REPLACE("Desktop_Readership", ',')::NUMBER
    tables = {"RAW.D.SOV": {"columns": {'"Desktop_Readership"': {"gen": "template", "template": "desktop_readership_{hex}"},
                                        '"Brand"': {"gen": "template", "template": "brand_{hex}"}}}}
    f = fitter(tables=tables, bounds={})
    f.sources_of = lambda uid: ["RAW.D.SOV"]
    assert f.retype_column("m", "DESKTOP_READERSHIP", "BIGINT", direct=True, made_up=True)
    columns = tables["RAW.D.SOV"]["columns"]
    assert columns['"Desktop_Readership"']["gen"] in ("dist", "sequence") and columns['"Brand"']["gen"] == "template"
    assert "DESKTOP_READERSHIP" not in columns


def test_a_reference_to_hashes_cast_to_a_number_makes_its_key_numbers():
    # GitLab's greenhouse_offer_custom_fields_source: offer_id::NUMBER, OFFER_ID referring to OFFERS.ID made up as hashes
    tree = parse('select offer_id::number as offer_id, user_id::number as user_id, try_cast(note as number) as n, '
                 'custom_field::varchar as f from "RAW".g.offer_custom_fields')
    tables = {"RAW.G.OFFERS": {"columns": {"ID": {"gen": "hash_id"}}},
              "RAW.G.OFFER_CUSTOM_FIELDS": {"columns": {"OFFER_ID": {"gen": "fk", "ref": "RAW.G.OFFERS"},
                                                        "USER_ID": {"gen": "dist", "type": "BIGINT"},
                                                        "NOTE": {"gen": "hash_id"}, "CUSTOM_FIELD": {"gen": "hash_id"}}}}
    f = fitter(trees={"m": tree}, tables=tables)
    f.sources_of = lambda uid: ["RAW.G.OFFER_CUSTOM_FIELDS"]
    retyped = []
    f.retype_column = lambda uid, name, hint, *a, **k: retyped.append((name, hint)) or True
    assert f.hash_cast_to_a_number("m", "100038 (22018): Numeric value '44b400e563c40755629a35d838b2987d' is not recognized")
    assert retyped == [("OFFER_ID", "BIGINT")]  # (TRY_CAST fails no build; a cast to text is no number)
    assert not f.hash_cast_to_a_number("m", "Numeric value 'abc' is not recognized")


def test_a_test_that_failed_on_dbt_2_says_how_many_rows_it_returned():
    from fauxflake.fit import _said

    assert _said({"status": "fail", "message": "Error", "failures": 18})["message"] == "Got 18 result(s), configured to fail if != 0"
    assert _said({"status": "error", "message": "Error", "failures": None})["message"] == "Error"  # (an error is its own words)
    assert _said({"status": "fail", "message": "Got 2 results, configured to fail if != 0", "failures": 2})["message"].startswith("Got 2 results")
