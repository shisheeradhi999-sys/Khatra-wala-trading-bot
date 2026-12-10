"""Index the bounded forward-sampling queue without sorting its full history."""

from sqlalchemy import Connection, text

revision = "0015_shadow_research_sampling_index"


def upgrade(connection: Connection) -> None:
    """Create a partial expression index for active forward episodes only."""
    connection.execute(
        text(
            "CREATE INDEX IF NOT EXISTS ix_shadow_research_forward_pending_order "
            "ON shadow_research_episodes "
            "((anchor_at IS NULL) DESC, last_probe_at, created_at) "
            "WHERE observation_mode = 'forward_live' "
            "AND state IN ('awaiting_price', 'tracking')"
        )
    )
