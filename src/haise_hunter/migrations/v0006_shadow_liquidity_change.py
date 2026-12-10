"""Persist source-observed liquidity change on shadow horizon outcomes."""

from sqlalchemy import Connection, inspect, text

revision = "0006_shadow_liquidity_change"


def upgrade(connection: Connection) -> None:
    columns = {
        column["name"] for column in inspect(connection).get_columns("shadow_research_outcomes")
    }
    if "liquidity_change_fraction" not in columns:
        connection.execute(
            text("ALTER TABLE shadow_research_outcomes ADD COLUMN liquidity_change_fraction FLOAT")
        )
