"""Unit tests for the `apply_watermark` Jinja macro: the ALTER it submits for an existing table."""

from pathlib import Path

import jinja2

from dbt.adapters.confluent.watermarks import Watermark

MACRO_FILE = (
    Path(__file__).resolve().parents[2]
    / "dbt/include/confluent/macros/materializations/models/helpers.sql"
)
RELATION = "`my_catalog`.`my_schema`.`my_table`"
WATERMARK = Watermark("event_ts", "`event_ts` - INTERVAL '5' SECOND")


def _apply(watermark, execute=True):
    """Render the real macro and return the (statement name, mode, SQL) tuples it submitted."""
    submitted = []

    def statement(name, execution_mode=None, hidden=False, caller=None):
        submitted.append((name, execution_mode, " ".join(caller().split())))
        return ""

    env = jinja2.Environment(extensions=["jinja2.ext.do"])
    env.globals.update(statement=statement, execute=execute)
    module = env.from_string(MACRO_FILE.read_text()).make_module(vars=env.globals)
    module.apply_watermark(RELATION, watermark)
    return submitted


def test_modifies_the_watermark_of_the_existing_table():
    assert _apply(WATERMARK) == [
        (
            "apply_watermark",
            "streaming_ddl",
            f"ALTER TABLE {RELATION} MODIFY WATERMARK FOR `event_ts` AS "
            "`event_ts` - INTERVAL '5' SECOND",
        )
    ]


def test_no_watermark_config_submits_nothing():
    assert _apply(None) == []


def test_nothing_is_submitted_at_parse_time():
    assert _apply(WATERMARK, execute=False) == []
