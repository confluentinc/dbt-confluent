"""Pure-string tests for ConfluentAdapter.parse_unit_test_ctes.

dbt-core compiles a unit test as: no model `with` ->
    with <fixture CTEs joined by ', '> <main>
and with a model-level `with` -> the fixture CTEs go right after WITH
(and RECURSIVE), then ', ', then the model's remaining text. The adapter must
remove only the fixture CTEs and keep the model's own.
"""

import re
from collections.abc import Sequence

import pytest

from dbt.adapters.confluent.cte import FixtureCte, ParsedUnitTestCtes
from tests.unit.test_impl_misc import _adapter

SEPARATORS = {
    "comma-space": ", ",
    "comma-newline": ",\n",
    "comma-blank-line": ",\n\n",
    "comma-tab": ",\t",
    "comma-crlf": ",\r\n",
    "space-comma-newline": " ,\n",
}

MAIN = "select * from t"


def fixture(name: str, body: str = "select 1 as id") -> dict[str, str]:
    """An extra_ctes entry as dbt-core builds it."""
    return {"sql": f" __dbt__cte__{name} as (\n{body}\n)"}


def compile_sql(
    fixtures: list[dict[str, str]],
    main: str,
    own_ctes: Sequence[str] = (),
    sep: str = ", ",
    recursive: bool = False,
) -> str:
    """Build compiled_sql the way dbt-core does. `own_ctes` are the model's own
    CTE definitions (without leading `with`)."""
    keyword = "with recursive" if recursive else "with"
    fixtures_sql = sep.join(f["sql"] for f in fixtures)  # each has a leading space
    if own_ctes:
        own_sql = ", ".join(own_ctes)
        return f"{keyword}{fixtures_sql}, {own_sql} {main}"
    return f"{keyword}{fixtures_sql} {main}"


def squash(sql: str) -> str:
    """Whitespace-insensitive form, for outputs where the adapter re-emits a
    WITH clause and the exact spacing is its choice."""
    return (
        re.sub(r"\s+", " ", sql).strip().replace(" ,", ",").replace("( ", "(").replace(" )", ")")
    )


def parse(extra_ctes: list[dict[str, str]], compiled_sql: str) -> ParsedUnitTestCtes:
    return _adapter().parse_unit_test_ctes(extra_ctes, compiled_sql)


class TestFixtureOnly:
    def test_one_fixture(self) -> None:
        fix = fixture("a")
        result = parse([fix], compile_sql([fix], MAIN))
        assert result.main_sql == MAIN
        assert result.ctes == [
            FixtureCte(
                cte_name="__dbt__cte__a",
                body="\nselect 1 as id\n",
                original_identifier="a",
            )
        ]

    def test_several_fixtures(self) -> None:
        fixes = [fixture("a"), fixture("b", "select 2 as id"), fixture("c", "select 3 as id")]
        result = parse(fixes, compile_sql(fixes, MAIN))
        assert result.main_sql == MAIN
        assert [c.cte_name for c in result.ctes] == [
            "__dbt__cte__a",
            "__dbt__cte__b",
            "__dbt__cte__c",
        ]
        assert [c.original_identifier for c in result.ctes] == ["a", "b", "c"]
        assert "select 2 as id" in result.ctes[1].body

    def test_with_recursive_fixtures_only_drops_both_keywords(self) -> None:
        fix = fixture("a")
        result = parse([fix], compile_sql([fix], MAIN, recursive=True))
        assert result.main_sql == MAIN

    @pytest.mark.parametrize("sep", SEPARATORS.values(), ids=SEPARATORS.keys())
    def test_separator_variants_give_identical_output(self, sep: str) -> None:
        fixes = [fixture("a"), fixture("b", "select 2 as id"), fixture("c", "select 3 as id")]
        result = parse(fixes, compile_sql(fixes, MAIN, sep=sep))
        assert result.main_sql == MAIN
        assert [c.cte_name for c in result.ctes] == [
            "__dbt__cte__a",
            "__dbt__cte__b",
            "__dbt__cte__c",
        ]

    @pytest.mark.parametrize("sep", SEPARATORS.values(), ids=SEPARATORS.keys())
    def test_separator_variants_with_own_cte_give_identical_output(self, sep: str) -> None:
        fixes = [fixture("a"), fixture("b")]
        own = "own as (select id from __dbt__cte__a)"
        result = parse(fixes, compile_sql(fixes, MAIN, own_ctes=[own], sep=sep))
        assert squash(result.main_sql) == f"with {own} {MAIN}"


class TestOwnCteSeparators:
    @pytest.mark.parametrize("sep", SEPARATORS.values(), ids=SEPARATORS.keys())
    def test_separator_after_last_fixture_and_between_own_ctes(self, sep: str) -> None:
        fixes = [fixture("a"), fixture("b")]
        own = ["first as (select id from __dbt__cte__a)", "second as (select id from first)"]
        sql = f"with{sep.join(f['sql'] for f in fixes)}{sep}{sep.join(own)} {MAIN}"
        result = parse(fixes, sql)
        assert squash(result.main_sql) == f"with {', '.join(own)} {MAIN}"


class TestOwnCtesKept:
    def test_one_own_cte_kept(self) -> None:
        fix = fixture("a")
        own = "own as (select id from __dbt__cte__a)"
        main = "select * from own"
        result = parse([fix], compile_sql([fix], main, own_ctes=[own]))
        assert squash(result.main_sql) == f"with {own} {main}"
        assert [c.cte_name for c in result.ctes] == ["__dbt__cte__a"]

    def test_several_own_ctes_kept_in_order_with_chain(self) -> None:
        fixes = [fixture("a"), fixture("b")]
        own = [
            "first as (select id from __dbt__cte__a)",
            "second as (select id from first join __dbt__cte__b using (id))",
            "third as (select id from second)",
        ]
        main = "select * from third"
        result = parse(fixes, compile_sql(fixes, main, own_ctes=own))
        assert squash(result.main_sql) == f"with {', '.join(own)} {main}"
        assert [c.cte_name for c in result.ctes] == ["__dbt__cte__a", "__dbt__cte__b"]

    def test_with_recursive_re_emitted_when_own_ctes_remain(self) -> None:
        fix = fixture("a")
        own = "r as (select id from __dbt__cte__a union all select id + 1 from r where id < 5)"
        main = "select * from r"
        result = parse([fix], compile_sql([fix], main, own_ctes=[own], recursive=True))
        assert squash(result.main_sql) == f"with recursive {own} {main}"

    def test_own_cte_named_like_fixture_prefix_is_kept(self) -> None:
        # A name that merely starts with a fixture's name is not that fixture.
        fix = fixture("a")
        own = "__dbt__cte__a_extra as (select 1 as id)"
        main = "select * from __dbt__cte__a_extra"
        result = parse([fix], compile_sql([fix], main, own_ctes=[own]))
        assert squash(result.main_sql) == f"with {own} {main}"

    def test_own_cte_body_mentioning_fixture_name_is_kept_intact(self) -> None:
        fix = fixture("a")
        own = "own as (select '__dbt__cte__a' as label, id from __dbt__cte__a)"
        main = "select * from own"
        result = parse([fix], compile_sql([fix], main, own_ctes=[own]))
        assert squash(result.main_sql) == f"with {own} {main}"

    @pytest.mark.parametrize(
        "own",
        [
            '"my cte" as (select 1 as id)',
            "`my cte` as (select 1 as id)",
            '"as (, x" as (select 1 as id)',
            "with_cols(a, b) as (select 1, 2)",
        ],
        ids=["double-quoted", "backtick-quoted", "quoted-decoy-chars", "column-list"],
    )
    def test_quoted_names_and_column_lists_kept(self, own: str) -> None:
        fix = fixture("a")
        main = "select * from t"
        result = parse([fix], compile_sql([fix], main, own_ctes=[own]))
        assert squash(result.main_sql) == f"with {own} {main}"


class TestFixtureBodyDecoys:
    @pytest.mark.parametrize(
        "body",
        [
            "select * from (select * from (select 1 as id) x) y",
            "select ')' as id, '(' as other",
            "select 'it''s, ), as (' as id",
            "-- leading comment with ) and , and as (\nselect 1 as id",
            "/* block ) comment, */ select 1 as id",
            "select concat('a', ')') as id from (values (1)) v(x)",
        ],
        ids=[
            "nested-parens",
            "paren-strings",
            "escaped-quote",
            "line-comment",
            "block-comment",
            "mixed",
        ],
    )
    @pytest.mark.parametrize("with_own", [False, True], ids=["fixtures-only", "own-cte-after"])
    def test_decoys_do_not_confuse_stripping(self, body: str, with_own: bool) -> None:
        fixes = [fixture("a", body), fixture("b", body)]
        own = ["own as (select 1 as id)"] if with_own else []
        main = "select * from own" if with_own else MAIN
        result = parse(fixes, compile_sql(fixes, main, own_ctes=own, sep=",\n\n"))
        expected = f"with {own[0]} {main}" if with_own else main
        assert squash(result.main_sql) == squash(expected)
        # Bodies come back from the fixture's own sql, untouched
        assert [c.body for c in result.ctes] == [f"\n{body}\n", f"\n{body}\n"]


class TestEdges:
    def test_no_fixtures_returns_compiled_sql_unchanged(self) -> None:
        own = "own as (select 1 as id)"
        sql = f"with {own} select * from own"
        result = parse([], sql)
        assert result == ParsedUnitTestCtes(ctes=[], main_sql=sql)

    def test_malformed_fixture_raises(self) -> None:
        with pytest.raises(ValueError):
            parse([{"sql": "no_as_keyword_here"}], "select 1")

    @pytest.mark.parametrize(
        ("compiled_sql", "message"),
        [
            ("with __dbt__cte__a", "has no AS"),
            ("with __dbt__cte__a as (select 1", "unbalanced parentheses"),
            ("with", "reached the end"),
            ("with recursive", "reached the end"),
            ("with __dbt__cte__a as (select 1),", "reached the end"),
            # A CTE missing its AS must not borrow the AS from the main query.
            ("with __dbt__cte__a (x) select cast(1 as int) as y", "has no AS"),
            ("with __DBT__CTE__A as (select 1) select 1", "fixture CTEs not found"),
        ],
        ids=[
            "no-as",
            "unbalanced-parens",
            "bare-with",
            "bare-with-recursive",
            "trailing-comma",
            "no-as-with-later-as-in-main",
            "fixture-name-differs-in-case",
        ],
    )
    def test_malformed_with_clause_raises_instead_of_hanging(
        self, compiled_sql: str, message: str
    ) -> None:
        with pytest.raises(ValueError, match=message):
            parse([fixture("a")], compiled_sql)

    def test_backtick_quoted_fixture_name_is_stripped(self) -> None:
        compiled = "with `__dbt__cte__a` as (select 1), own as (select 2) select * from own"
        result = parse([fixture("a")], compiled)
        assert squash(result.main_sql) == "with own as (select 2) select * from own"

    def test_column_list_and_materialized_hint_are_skipped(self) -> None:
        compiled = (
            "with __dbt__cte__a (x) as not materialized (select 1), "
            "own (y) as materialized (select 2) select * from own"
        )
        result = parse([fixture("a")], compiled)
        assert (
            squash(result.main_sql) == "with own (y) as materialized (select 2) select * from own"
        )
