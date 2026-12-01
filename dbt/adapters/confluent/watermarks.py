"""Validation and DDL rendering for the `watermark` model config."""

from dataclasses import dataclass
from typing import Any

from dbt_common.exceptions import CompilationError

# `CREATE ... AS SELECT` materializations: Flink infers the columns, so no contract is needed.
COLUMN_INFERRING_MATERIALIZATIONS = frozenset({"table", "materialized_table"})

_ALLOWED_KEYS = frozenset({"column", "expression"})


@dataclass(frozen=True)
class Watermark:
    """A validated `watermark` config."""

    column: str
    expression: str

    def render(self) -> str:
        """`WATERMARK FOR ...`, as a column-block entry or after `ALTER TABLE ... MODIFY`."""
        return f"WATERMARK FOR `{self.column}` AS {self.expression}"


def parse_watermark(watermark: object, model_config: Any) -> Watermark | None:
    """Validate the raw `watermark` config and return it typed (None when unset).

    Raises CompilationError unless it's a dict with exactly a non-empty string `column` (no
    backticks) and `expression`, on a model that can render it: a `streaming_table` needs an
    enforced contract to supply the other columns; `table` and `materialized_table` don't.
    `model_config` is the Jinja config object (anything with `.get`).
    """
    if watermark is None:
        return None
    shape_error = (
        "'watermark' config must be a mapping with non-empty string 'column' and 'expression' keys"
    )
    if not isinstance(watermark, dict):
        raise CompilationError(shape_error)
    for key in ("column", "expression"):
        value = watermark.get(key)
        if not isinstance(value, str) or not value.strip():
            raise CompilationError(shape_error)
    if "`" in watermark["column"]:
        raise CompilationError(
            f"'watermark.column' must not contain backtick characters; got: {watermark['column']}"
        )
    unknown = set(watermark) - _ALLOWED_KEYS
    if unknown:
        raise CompilationError(
            f"'watermark' has unknown key '{sorted(unknown)[0]}'. "
            "Allowed keys: 'column', 'expression'"
        )
    contract = model_config.get("contract")
    if model_config.get("materialized") not in COLUMN_INFERRING_MATERIALIZATIONS and not (
        contract and contract.enforced
    ):
        raise CompilationError(
            "'watermark' requires an enforced contract (config(contract={'enforced': true})) "
            "on this materialization, because the watermark is declared inside the table's "
            "column definitions, which the contract provides."
        )
    return Watermark(column=watermark["column"], expression=watermark["expression"])


def append_watermark(columns_ddl: str, watermark: Watermark) -> str:
    """Add `WATERMARK FOR <column> AS <expression>` as the last entry of a parenthesized
    column/constraint block, such as dbt's `get_table_columns_and_constraints()`. An empty
    `columns_ddl` (no contract) yields a block holding only the watermark."""
    entry = watermark.render()
    body = columns_ddl.rstrip()
    if not body:
        return f"(\n  {entry}\n)"
    if not body.endswith(")"):
        raise CompilationError(
            "Cannot add a watermark: the contract's column definitions are not a "
            f"parenthesized block: {columns_ddl!r}"
        )
    return f"{body[:-1].rstrip()},\n  {entry}\n)"
