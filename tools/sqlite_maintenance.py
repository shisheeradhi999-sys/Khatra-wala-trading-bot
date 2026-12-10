"""Command-line compatibility wrapper for the packaged SQLite utility."""

from haise_hunter.database_maintenance import backup_database, main, restore_database

__all__ = ["backup_database", "restore_database"]


if __name__ == "__main__":
    main()
