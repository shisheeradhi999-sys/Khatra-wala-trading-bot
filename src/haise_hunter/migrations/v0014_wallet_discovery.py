"""Persist provenance for automatically discovered public wallet candidates."""

from sqlalchemy import Connection, inspect, text

revision = "0014_wallet_discovery"


def upgrade(connection: Connection) -> None:
    columns = {row["name"] for row in inspect(connection).get_columns("tracked_wallets")}
    additions = (
        ("discovery_source", "VARCHAR(48) NOT NULL DEFAULT 'manual'"),
        ("discovery_evidence", "JSON NOT NULL DEFAULT '{}'"),
        ("discovered_at", "TIMESTAMP NULL"),
        ("last_polled_at", "TIMESTAMP NULL"),
    )
    for name, declaration in additions:
        if name not in columns:
            connection.execute(text(f"ALTER TABLE tracked_wallets ADD COLUMN {name} {declaration}"))
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_tracked_wallets_source_watch "
            "ON tracked_wallets (discovery_source, watch_enabled)"
        )
    )
