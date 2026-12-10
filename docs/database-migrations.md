# Database migrations

Schema upgrades run transactionally during `initialize_database()` and are tracked in `schema_migrations`. New installations create the current ORM metadata first; the same revision then verifies required indexes. Existing installations receive only explicit, versioned upgrades.

Current revisions:

- `0002_position_strategy_id` adds nullable `positions.strategy_id` and its index on SQLite or PostgreSQL.
- `0003_position_management_evidence` adds source timestamps for token liquidity/market-cap observations, and position cost-basis/liquidity/partial-exit fields. Existing positions backfill `remaining_cost_basis_sol` from their original `entry_cost_sol` when available. `position_fills` is created from current ORM metadata and records confirmed simulated exits.

Add future revisions as new modules in `src/haise_hunter/migrations/`. Each module must expose a unique `revision` and an idempotent synchronous `upgrade(connection)` function. Register it in `initialize_database()` after testing both a fresh database and an older schema. Never rewrite an applied revision. The `tools/sqlite_maintenance.py` utility makes a consistent SQLite online backup or restores into a new destination and refuses to overwrite existing files. PostgreSQL backups remain an operator-run `pg_dump`/`pg_restore` procedure; test the restore separately before relying on it.
