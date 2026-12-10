"""Add indexes used by the high-frequency authenticated dashboard reads."""

from sqlalchemy import Connection, inspect, text

revision = "0012_dashboard_query_indexes"

INDEX_STATEMENTS = (
    "CREATE INDEX IF NOT EXISTS ix_tokens_last_event_at ON tokens (last_event_at)",
    "CREATE INDEX IF NOT EXISTS ix_tokens_score_last_event ON tokens (score, last_event_at)",
    "CREATE INDEX IF NOT EXISTS ix_chain_events_observed_id ON chain_events (observed_at, id)",
    "CREATE INDEX IF NOT EXISTS ix_token_observation_time_id ON token_observations (observed_at, id)",
    "CREATE INDEX IF NOT EXISTS ix_positions_mode_state_closed ON positions (mode, state, closed_at)",
    "CREATE INDEX IF NOT EXISTS ix_trade_orders_mode_requested ON trade_orders (mode, requested_at)",
    "CREATE INDEX IF NOT EXISTS ix_shadow_research_episode_mode_kind_created "
    "ON shadow_research_episodes (observation_mode, episode_kind, created_at)",
    "CREATE INDEX IF NOT EXISTS ix_shadow_research_episode_created "
    "ON shadow_research_episodes (created_at)",
    "CREATE INDEX IF NOT EXISTS ix_shadow_research_outcome_status_horizon_episode "
    "ON shadow_research_outcomes (status, horizon_minutes, episode_id)",
)


def upgrade(connection: Connection) -> None:
    requirements = {
        "ix_tokens_last_event_at": ("tokens", {"last_event_at"}),
        "ix_tokens_score_last_event": ("tokens", {"score", "last_event_at"}),
        "ix_chain_events_observed_id": ("chain_events", {"observed_at", "id"}),
        "ix_token_observation_time_id": ("token_observations", {"observed_at", "id"}),
        "ix_positions_mode_state_closed": ("positions", {"mode", "state", "closed_at"}),
        "ix_trade_orders_mode_requested": ("trade_orders", {"mode", "requested_at"}),
        "ix_shadow_research_episode_mode_kind_created": (
            "shadow_research_episodes",
            {"observation_mode", "episode_kind", "created_at"},
        ),
        "ix_shadow_research_episode_created": ("shadow_research_episodes", {"created_at"}),
        "ix_shadow_research_outcome_status_horizon_episode": (
            "shadow_research_outcomes",
            {"status", "horizon_minutes", "episode_id"},
        ),
    }
    inspector = inspect(connection)
    tables = set(inspector.get_table_names())
    available = {
        table: {column["name"] for column in inspector.get_columns(table)}
        for table, _columns in requirements.values()
        if table in tables
    }
    for statement in INDEX_STATEMENTS:
        index_name = statement.split(" ON ", 1)[0].split()[-1]
        table, columns = requirements[index_name]
        if table in available and columns.issubset(available[table]):
            connection.execute(text(statement))
