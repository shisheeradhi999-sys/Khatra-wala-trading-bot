"""Record availability of append-only shadow research tables."""

from sqlalchemy import Connection, inspect, text

revision = "0005_shadow_research"


def upgrade(connection: Connection) -> None:
    """Ensure the tables have been created by metadata before recording the revision."""
    names = set(inspect(connection).get_table_names())
    expected = {
        "shadow_research_episodes",
        "shadow_research_marks",
        "shadow_research_outcomes",
    }
    missing = expected - names
    if missing:
        raise RuntimeError("Shadow research schema tables were not created")
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_shadow_research_episode_pending "
            "ON shadow_research_episodes (state, last_probe_at)"
        )
    )
