from sqlalchemy import Connection, inspect, text

revision = "0002_position_strategy_id"


def upgrade(connection: Connection) -> None:
    """Add strategy attribution to existing and new position tables."""
    columns = {column["name"] for column in inspect(connection).get_columns("positions")}
    if "strategy_id" not in columns:
        connection.execute(text("ALTER TABLE positions ADD COLUMN strategy_id VARCHAR(64)"))
    connection.execute(
        text("CREATE INDEX IF NOT EXISTS ix_positions_strategy_id ON positions(strategy_id)")
    )
