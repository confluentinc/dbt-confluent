"""CTE handling for unit tests: removing the fixture CTEs dbt-core injects."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

import sqlparse
import sqlparse.lexer
import sqlparse.tokens

FIXTURE_CTE_PREFIX = "__dbt__cte__"


@dataclass(frozen=True)
class FixtureCte:
    """A fixture CTE dbt-core injected for a unit test `given` input."""

    cte_name: str  # `__dbt__cte__<original_identifier>`
    body: str  # the fixture query between the CTE's outer parentheses
    original_identifier: str  # the identifier of the relation the fixture stands in for


@dataclass(frozen=True)
class ParsedUnitTestCtes:
    """A unit test's compiled SQL split into its fixture CTEs and the query to test."""

    ctes: list[FixtureCte]
    main_sql: str  # the compiled SQL with the fixture CTEs removed (own CTEs kept)


def parse_fixture_cte(cte_sql: str) -> FixtureCte:
    """Parse one `extra_ctes` entry's sql: ` __dbt__cte__<name> as (\n<fixture_sql>\n)`.

    Raises ValueError if the entry has no ` as (`.
    """
    cte_sql = cte_sql.strip()
    as_idx = cte_sql.index(" as (")
    cte_name = cte_sql[:as_idx].strip()
    return FixtureCte(
        cte_name=cte_name,
        body=cte_sql[as_idx + 5 : -1],  # skip " as (" and trailing ")"
        original_identifier=cte_name.replace(FIXTURE_CTE_PREFIX, ""),
    )


def parse_unit_test_ctes(
    extra_ctes: Iterable[Mapping[str, Any]], compiled_sql: str
) -> ParsedUnitTestCtes:
    """Split a unit test's compiled SQL into its fixture CTEs and the main query."""
    ctes = [parse_fixture_cte(cte["sql"]) for cte in extra_ctes]
    main_sql = compiled_sql
    if ctes:
        main_sql = strip_fixture_ctes(compiled_sql, {c.cte_name for c in ctes})
    return ParsedUnitTestCtes(ctes=ctes, main_sql=main_sql)


def strip_fixture_ctes(sql: str, fixture_names: set[str]) -> str:
    """Remove the named fixture CTEs from the leading `WITH [RECURSIVE]` clause of `sql`.

    The clause is `<name> [(cols)] AS [MATERIALIZED] (<query>)` repeated, joined by commas, and
    ends at the first CTE with no trailing comma. Own CTEs are kept in order.
    """
    toks = list(sqlparse.lexer.tokenize(sql))
    # Indices of the real tokens, skipping whitespace (incl. newlines) and comments.
    sig = [
        i
        for i, (t, _) in enumerate(toks)
        if t not in sqlparse.tokens.Whitespace and t not in sqlparse.tokens.Comment
    ]

    def word(k: int) -> str:
        return toks[sig[k]][1].upper() if k < len(sig) else ""

    def text(start: int, end: int) -> str:
        return "".join(v for _, v in toks[start:end])

    if word(0) != "WITH":
        return sql
    recursive = word(1) == "RECURSIVE"
    k = 1 + recursive
    kept = []
    while True:
        first, name = k, toks[sig[k]][1]
        while word(k) != "AS":
            k += 1
        depth = 0
        while True:  # consume through the paren group that closes the CTE body
            k += 1
            depth += {"(": 1, ")": -1}.get(toks[sig[k]][1], 0)
            if depth == 0 and toks[sig[k]][1] == ")":
                break
        k += 1
        if name not in fixture_names:
            kept.append(text(sig[first], sig[k - 1] + 1))
        if word(k) != ",":
            break
        k += 1
    rest = text(sig[k - 1] + 1, len(toks)).lstrip()
    if not kept:
        return rest
    return f"with{' recursive' if recursive else ''} {', '.join(kept)} {rest}"
