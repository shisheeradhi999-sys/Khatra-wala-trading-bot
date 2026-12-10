"""Add reversible public-wallet monitoring state without deleting wallet history."""

from sqlalchemy import Connection, inspect, text

revision = "0004_wallet_watchlist_state"


def upgrade(connection: Connection) -> None:
    inspector = inspect(connection)
    if "tracked_wallets" not in inspector.get_table_names():
        return
    columns = {column["name"] for column in inspector.get_columns("tracked_wallets")}
    if "watch_enabled" not in columns:
        connection.execute(
            text(
                "ALTER TABLE tracked_wallets ADD COLUMN watch_enabled BOOLEAN NOT NULL DEFAULT TRUE"
            )
        )
    if "removed_at" not in columns:
        connection.execute(text("ALTER TABLE tracked_wallets ADD COLUMN removed_at TIMESTAMP"))
