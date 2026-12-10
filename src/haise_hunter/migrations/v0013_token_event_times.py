"""Persist source creation and locally observed migration timestamps."""

from sqlalchemy import Connection, inspect, text

revision = "0013_token_event_times"


def upgrade(connection: Connection) -> None:
    columns = {row["name"] for row in inspect(connection).get_columns("tokens")}
    if "source_created_at" not in columns:
        connection.execute(text("ALTER TABLE tokens ADD COLUMN source_created_at TIMESTAMP NULL"))
    if "migration_observed_at" not in columns:
        connection.execute(
            text("ALTER TABLE tokens ADD COLUMN migration_observed_at TIMESTAMP NULL")
        )
    # Backfill only timestamped observations explicitly stored for the matching
    # event type. The create event's source timestamp is the only available source
    # for actual token age; tokens without one remain unknown. Keep the existence
    # check as a mint-correlated scalar lookup. An EXISTS predicate lets SQLite
    # choose the event_type-only index and rescan all events of that type once per
    # token, which turns startup into a quadratic operation on growing databases.
    connection.execute(
        text(
            "UPDATE tokens SET source_created_at = ("
            "SELECT source_timestamp FROM token_observations "
            "WHERE token_observations.mint = tokens.mint "
            "AND token_observations.event_type = 'create' "
            "AND token_observations.source_timestamp IS NOT NULL "
            "ORDER BY token_observations.observed_at, token_observations.id LIMIT 1) "
            "WHERE tokens.source_created_at IS NULL AND (SELECT source_timestamp FROM token_observations "
            "WHERE token_observations.mint = tokens.mint "
            "AND token_observations.event_type = 'create' "
            "AND token_observations.source_timestamp IS NOT NULL "
            "ORDER BY token_observations.observed_at, token_observations.id LIMIT 1) IS NOT NULL"
        )
    )
    connection.execute(
        text(
            "UPDATE tokens SET migration_observed_at = ("
            "SELECT observed_at FROM token_observations "
            "WHERE token_observations.mint = tokens.mint "
            "AND token_observations.event_type = 'migration' "
            "ORDER BY token_observations.observed_at, token_observations.id LIMIT 1) "
            "WHERE tokens.migrated = 1 AND tokens.migration_observed_at IS NULL AND (SELECT observed_at FROM token_observations "
            "WHERE token_observations.mint = tokens.mint "
            "AND token_observations.event_type = 'migration' "
            "ORDER BY token_observations.observed_at, token_observations.id LIMIT 1) IS NOT NULL"
        )
    )
