"""The spec on disk: the JSON Schema editors check it with, the fauxflake/ folder of source tables, `fauxflake sample`."""

import json
from pathlib import Path

import jsonschema
import yaml
from click.testing import CliRunner

from fauxflake.cli import main
from fauxflake.spec import Spec
from fauxflake.specfile import SpecFiles

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = json.loads((ROOT / "docs" / "schema" / "fauxflake.schema.json").read_text())


def test_the_specs_in_the_repository_fit_the_schema():
    validator = jsonschema.Draft202012Validator(SCHEMA)
    for path in [ROOT / "examples" / "minimal" / "fauxflake.yml", ROOT / "examples" / "jaffle-shop" / "fauxflake.yml",
                 ROOT / "tests" / "projects" / "kitchen_sink" / "fauxflake.yml"]:
        raw = json.loads(json.dumps(yaml.safe_load(path.read_text()), default=str))
        assert [e.message for e in validator.iter_errors(raw)] == [], path


def test_the_schema_names_a_mistake():
    validator = jsonschema.Draft202012Validator(SCHEMA)
    raw = {"start": "2025-01-01", "tables": {"RAW.APP.USERS": {"columns": {
        "ID": {"gen": "sequense"}, "PLAN": {"gen": "categorical"}, "OWNER": {"gen": "fk"}}}}}
    errors = {e.absolute_path[-1]: e.message for e in validator.iter_errors(raw)}
    assert "sequense" in errors["gen"] or "sequense" in str(errors)
    assert "'ref' is a required property" in errors["OWNER"]
    assert "PLAN" in errors  # (a categorical with neither values nor every)


TOP = """seed: 1
start: '2025-01-01'
tables:
  RAW.APP.ACCOUNTS:
    volume: {rows_per_day: 50}
    columns:
      ACCOUNT_ID: {gen: sequence}
"""
FOLDER = """tables:
  RAW.STRIPE.CHARGES:
    volume: {rows_per_day: 200}
    columns:
      CHARGE_ID: {gen: hash_id}
      ACCOUNT_ID: {gen: fk, ref: RAW.APP.ACCOUNTS}
      AMOUNT: {gen: dist, p: [0, 1], v: [1, 500], round: 2}
"""


def test_tables_in_the_fauxflake_folder_belong_to_the_spec(tmp_path):
    (tmp_path / "fauxflake.yml").write_text(TOP)
    (tmp_path / "fauxflake" / "stripe").mkdir(parents=True)
    (tmp_path / "fauxflake" / "stripe" / "charges.yml").write_text(FOLDER)
    spec = Spec.load(tmp_path / "fauxflake.yml")
    assert set(spec.tables) == {"RAW.APP.ACCOUNTS", "RAW.STRIPE.CHARGES"}
    # written back where each table was: the folder's file keeps its own, the top file the rest
    files = SpecFiles(tmp_path / "fauxflake.yml")
    files.raw["tables"]["RAW.STRIPE.CHARGES"]["volume"]["rows_per_day"] = 300
    files.raw["tables"]["RAW.APP.EVENTS"] = {"columns": {"EVENT_ID": {"gen": "sequence"}}}
    files.write()
    top = yaml.safe_load((tmp_path / "fauxflake.yml").read_text())
    nested = yaml.safe_load((tmp_path / "fauxflake" / "stripe" / "charges.yml").read_text())
    assert set(top["tables"]) == {"RAW.APP.ACCOUNTS", "RAW.APP.EVENTS"} and top["seed"] == 1
    assert set(nested) == {"tables"} and nested["tables"]["RAW.STRIPE.CHARGES"]["volume"]["rows_per_day"] == 300
    # a table in two files is a mistake to name, not to guess at
    (tmp_path / "fauxflake" / "again.yml").write_text(FOLDER)
    try:
        Spec.load(tmp_path / "fauxflake.yml")
    except ValueError as e:
        assert "RAW.STRIPE.CHARGES is in both" in str(e)
    else:
        raise AssertionError("a table in two files was accepted")


def test_sample_shows_what_a_table_s_spec_makes(tmp_path):
    (tmp_path / "fauxflake.yml").write_text(TOP)
    (tmp_path / "fauxflake").mkdir()
    (tmp_path / "fauxflake" / "stripe.yml").write_text(FOLDER)
    out = CliRunner().invoke(main, ["sample", "--spec", str(tmp_path / "fauxflake.yml"), "charges", "-n", "3"])
    assert out.exit_code == 0, out.output
    lines = out.output.splitlines()
    assert lines[0] == "RAW.STRIPE.CHARGES" and lines[1].split() == ["CHARGE_ID", "ACCOUNT_ID", "AMOUNT"]
    assert len([line for line in lines[3:] if line.strip()]) == 3
    missing = CliRunner().invoke(main, ["sample", "--spec", str(tmp_path / "fauxflake.yml"), "nope"])
    assert missing.exit_code != 0 and "no table nope" in missing.output
