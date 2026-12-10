"""Verify persistent independent paper-research portfolio tables."""

from sqlalchemy import Connection, inspect

revision = "0011_research_portfolios"


def upgrade(connection: Connection) -> None:
    expected = {
        "research_portfolio_accounts",
        "research_portfolio_positions",
        "research_portfolio_ledger",
    }
    missing = expected - set(inspect(connection).get_table_names())
    if missing:
        raise RuntimeError("Research portfolio schema tables were not created")
