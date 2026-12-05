"""CTE handling for unit tests: removing the fixture CTEs dbt-core injects."""

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

import sqlparse
import sqlparse.lexer
import sqlparse.tokens

FIXTURE_CTE_PREFIX = "__dbt__cte__"
_AS_OPEN_PAREN = re.compile(r"\s+as\s*\(", re.IGNORECASE)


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
    """Parse one `extra_ctes` entry's sql: `__dbt__cte__<name> as (\n<fixture_sql>\n)`.

    Raises ValueError if the entry has no `as (`.

    Provenance: `extra_ctes` holds only the CTEs dbt-core itself generates and injects (one per
    `given` input), never CTEs the user wrote in the model SQL; those stay in the compiled SQL
    and are handled by `strip_fixture_ctes`. dbt-core builds each entry as
    `<name> as (\n<sql>\n)`, so the name is a bare `__dbt__cte__<identifier>` and the first
    `as (` is the CTE's own. The regex tolerates whitespace/case differences in that format.
    """
    cte_sql = cte_sql.strip()
    match = _AS_OPEN_PAREN.search(cte_sql)
    if match is None:
        raise ValueError(f"Fixture CTE has no `as (`: {cte_sql!r}")
    cte_name = cte_sql[: match.start()]
    return FixtureCte(
        cte_name=cte_name,
        body=cte_sql[match.end() : -1],  # skip through "as (" and the trailing ")"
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

    def malformed(reason: str) -> ValueError:
        return ValueError(f"Malformed WITH clause: {reason}: {sql!r}")

    def value(k: int) -> str:
        """The k-th real token's text, or "" past the end."""
        return toks[sig[k]][1] if k < len(sig) else ""

    def word(k: int) -> str:
        return value(k).upper()

    def text(start: int, end: int) -> str:
        return "".join(v for _, v in toks[start:end])

    def close_of(k: int) -> int:
        """Index of the `)` closing the `(` at k."""
        depth = 0
        for j in range(k, len(sig)):
            depth += {"(": 1, ")": -1}.get(value(j), 0)
            if depth == 0:
                return j
        raise malformed("unbalanced parentheses")

    def ident(name: str) -> str:
        """An identifier without its backtick quoting: `foo` and foo are the same name."""
        if len(name) > 1 and name[0] == name[-1] == "`":
            return name[1:-1].replace("``", "`")
        return name

    if word(0) != "WITH":
        return sql
    fixture_idents = {ident(n) for n in fixture_names}
    stripped: set[str] = set()
    recursive = word(1) == "RECURSIVE"
    k = 1 + recursive
    kept = []
    while True:
        if k >= len(sig):
            raise malformed("expected a CTE name but reached the end")
        first, name = k, ident(value(k))
        k += 1
        if value(k) == "(":  # optional column list
            k = close_of(k) + 1
        if word(k) != "AS":
            raise malformed(f"CTE {name!r} has no AS")
        k += 1
        while value(k) not in ("(", ""):  # skip [NOT] MATERIALIZED
            k += 1
        k = close_of(k) + 1
        if name in fixture_idents:
            stripped.add(name)
        else:
            kept.append(text(sig[first], sig[k - 1] + 1))
        if word(k) != ",":
            break
        k += 1
    if stripped != fixture_idents:
        raise malformed(f"fixture CTEs not found {sorted(fixture_idents - stripped)}")
    rest = text(sig[k - 1] + 1, len(toks)).lstrip()
    if not kept:
        return rest
    return f"with{' recursive' if recursive else ''} {', '.join(kept)} {rest}"


_NULL_DEFAULT = re.compile(r"(?is)null|cast\s*\(\s*null\s+as\s.*\)")
_ITEM = re.compile(r"(?is)(.*)\bas\s+`((?:[^`]|``)+)`\s*")
_ROW_BOUNDARY = frozenset({"SELECT", "UNION", "LIMIT"})


def fixture_supplied_columns(body: str) -> list[str]:
    """The columns some row of a fixture body supplies a value for, in first-seen order.

    dbt-core renders every live column into every row, an omitted one as the null default
    `cast(null as <type>) as `col``; a column counts as supplied unless it is that (or a bare
    `null`) in every row. The scan is lexical: parentheses, backtick names and string literals
    are tokens, so none of their contents can split an item.
    """
    supplied: dict[str, None] = {}
    depth = 0
    item: list[str] = []

    def flush() -> None:
        match = _ITEM.fullmatch("".join(item).strip())
        item.clear()
        if match and not _NULL_DEFAULT.fullmatch(match[1].strip()):
            supplied[match[2].replace("``", "`")] = None

    for ttype, value in sqlparse.lexer.tokenize(body):
        if ttype in sqlparse.tokens.Comment:
            continue
        if depth == 0 and (
            value == ","
            or (ttype in sqlparse.tokens.Keyword and value.split()[0].upper() in _ROW_BOUNDARY)
        ):
            flush()
            continue
        depth += {"(": 1, ")": -1}.get(value, 0) if ttype in sqlparse.tokens.Punctuation else 0
        item.append(value)
    flush()
    return list(supplied)
