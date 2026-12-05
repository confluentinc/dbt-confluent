"""Pure-string tests for `dbt.adapters.confluent.cte.fixture_supplied_columns`.

Contract: `fixture_supplied_columns(body: str) -> list[str]` takes a fixture CTE body (the
`FixtureCte.body` text) and returns, in first-seen order and without duplicates, the unquoted
names of the columns for which at least one row of the body supplies a value.

dbt-core renders EVERY column of the live input into every row of the body: a column the YAML row
omits is rendered as a null default, `cast(null as <type>) as `col``, while a supplied one is
`cast(<value> as <type>) as `col``. Rows are joined by `union all`. So the aliases alone
are not the supplied columns: a column is "supplied" unless its value is the null default in
every row. (An explicit YAML `null` renders the same as the default and is deliberately not
reported: it is harmless.) Parsing is lexical and deterministic: nested parentheses, backtick
quoting and string literals are respected, and Flink's error text is never consulted.
"""

import pytest

from dbt.adapters.confluent.cte import fixture_supplied_columns


def body(*rows: str) -> str:
    """A fixture body as dbt-core renders it, from per-row `select` item lists."""
    return "\n-- Fixture for m\n" + "\nunion all\n".join(f"select {row}" for row in rows)


def item(value: str, type_: str, column: str) -> str:
    return f"\n    cast({value} as {type_})\n as `{column}`"


NULL_TAGS = "cast(null as ARRAY<BIGINT NOT NULL>) as `tags`"


@pytest.mark.parametrize(
    ("fixture_body", "expected"),
    [
        pytest.param(
            body(f"{item('1', 'BIGINT', 'id')}, {item('3', 'BIGINT', 'val')}, {NULL_TAGS}"),
            ["id", "val"],
            id="omitted-column-is-the-null-default",
        ),
        pytest.param(
            body(
                f"{item('1', 'BIGINT', 'id')}, {item('[1, 2]', 'ARRAY<BIGINT NOT NULL>', 'tags')}"
            ),
            ["id", "tags"],
            id="supplied-constructed-column",
        ),
        pytest.param(
            body(
                f"{item('1', 'BIGINT', 'id')}, cast(NULL  as  ARRAY<BIGINT>) as `tags`",
                f"{item('2', 'BIGINT', 'id')}, {item('[3]', 'ARRAY<BIGINT>', 'tags')}",
            ),
            ["id", "tags"],
            id="supplied-in-only-one-of-several-rows",
        ),
        pytest.param(
            body(
                f"{item('1', 'BIGINT', 'id')}, {NULL_TAGS}",
                f"{item('2', 'BIGINT', 'id')}, {NULL_TAGS}",
            ),
            ["id"],
            id="omitted-in-every-row-with-no-duplicate-names",
        ),
        pytest.param(
            body("cast(null as BIGINT) as `id`, null as `val`"),
            [],
            id="bare-null-and-all-null-row-supply-nothing",
        ),
        pytest.param(
            body(
                f"{item('1', 'BIGINT', 'id')}, "
                f"cast(map[1, cast(f(2, (3)) as INT)] as MAP<BIGINT, INT>) as `attrs`"
            ),
            ["id", "attrs"],
            id="nested-parentheses-in-a-value",
        ),
        pytest.param(
            body(
                "cast('a as `tags`, b)' as STRING) as `name`, "
                "cast('it''s null' as STRING) as `note`, " + NULL_TAGS
            ),
            ["name", "note"],
            id="column-name-decoy-inside-string-literal",
        ),
        pytest.param(
            body("cast(1 as BIGINT) as `weird name`, cast(null as STRING) as `as`"),
            ["weird name"],
            id="quoted-names-with-spaces-or-keywords",
        ),
        pytest.param(
            body("CAST(1 AS INT) AS `a`, CAST(NULL AS INT) AS `b`"),
            ["a"],
            id="uppercase-keywords",
        ),
        pytest.param(
            body("cast(1 as BIGINT) as `Id`", "cast(2 as BIGINT) as `Id`"),
            ["Id"],
            id="case-is-preserved-and-repeated-names-reported-once",
        ),
    ],
)
def test_returns_the_columns_some_row_supplies(fixture_body: str, expected: list[str]) -> None:
    assert fixture_supplied_columns(fixture_body) == expected


def test_zero_row_fixture_supplies_nothing() -> None:
    """dbt-core renders no rows as one all-default `select ... limit 0`."""
    zero_rows = "\nselect cast(null as BIGINT) as `id`, " + NULL_TAGS + "\nlimit 0"

    assert fixture_supplied_columns(zero_rows) == []
