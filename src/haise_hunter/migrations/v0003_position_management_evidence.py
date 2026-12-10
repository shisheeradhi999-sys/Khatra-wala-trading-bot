"""Persist remaining paper cost basis and source-timestamped liquidity evidence."""

from sqlalchemy import Connection, inspect, text

revision = "0003_position_management_evidence"


def upgrade(connection: Connection) -> None:
    """Add restart-safe partial-exit and liquidity observation fields."""
    inspector = inspect(connection)
    tables = set(inspector.get_table_names())
    if "tokens" in tables:
        columns = {column["name"] for column in inspector.get_columns("tokens")}
        if "market_cap_observed_at" not in columns:
            connection.execute(
                text("ALTER TABLE tokens ADD COLUMN market_cap_observed_at TIMESTAMP")
            )
        if "liquidity_observed_at" not in columns:
            connection.execute(
                text("ALTER TABLE tokens ADD COLUMN liquidity_observed_at TIMESTAMP")
            )
    if "positions" in tables:
        columns = {column["name"] for column in inspector.get_columns("positions")}
        if "remaining_cost_basis_sol" not in columns:
            connection.execute(
                text(
                    "ALTER TABLE positions ADD COLUMN remaining_cost_basis_sol FLOAT NOT NULL DEFAULT 0"
                )
            )
            if "entry_cost_sol" in columns:
                connection.execute(
                    text(
                        "UPDATE positions SET remaining_cost_basis_sol = entry_cost_sol "
                        "WHERE remaining_cost_basis_sol = 0"
                    )
                )
        if "entry_liquidity_sol" not in columns:
            connection.execute(text("ALTER TABLE positions ADD COLUMN entry_liquidity_sol FLOAT"))
        if "partial_take_profit_done" not in columns:
            connection.execute(
                text(
                    "ALTER TABLE positions ADD COLUMN partial_take_profit_done BOOLEAN NOT NULL DEFAULT FALSE"
                )
            )
