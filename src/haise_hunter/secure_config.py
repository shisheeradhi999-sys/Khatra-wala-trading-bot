"""Restricted atomic edits for the small set of operator-managed provider settings."""

from __future__ import annotations

import json
import os
import re
import stat
import tempfile
from pathlib import Path

_KEY_PATTERN = re.compile(r"^\s*([A-Z][A-Z0-9_]*)\s*=")


class ConfigurationWriteError(RuntimeError):
    """A safe-to-display failure while updating the local dotenv file."""


def atomic_update_env_file(path: Path, updates: dict[str, str | None]) -> list[str]:
    """Update only allowlisted keys; preserve all other lines and never return values."""
    allowed = {
        "HELIUS_API_KEY",
        "PUMP_RPC_DISCOVERY_ENABLED",
        "J7TRACKER_ACCESS_TOKEN",
        "J7TRACKER_WATCHED_HANDLES",
        "ANKR_API_KEY",
        "SOLANA_RPC_FALLBACK_URLS",
        "PAPER_ENTRY_STRATEGY",
        "TELEGRAM_BOT_TOKEN",
        "TELEGRAM_ALLOWED_CHAT_IDS",
        "TELEGRAM_ALLOWED_USER_IDS",
        "TELEGRAM_NOTIFICATION_CATEGORIES",
        "TELEGRAM_QUIET_HOURS",
    }
    if not updates or set(updates) - allowed:
        raise ConfigurationWriteError("The requested configuration fields are not allowed")
    if path.is_symlink() or not path.is_file():
        raise ConfigurationWriteError("The project dotenv file is missing or is not a regular file")
    try:
        original = path.read_text(encoding="utf-8")
        mode = stat.S_IMODE(path.stat().st_mode)
    except OSError:
        raise ConfigurationWriteError("The project dotenv file could not be read") from None

    newline = "\r\n" if "\r\n" in original else "\n"
    source_lines = original.splitlines()
    replacements = {key: _encode_value(value) for key, value in updates.items()}
    seen: set[str] = set()
    output: list[str] = []
    for line in source_lines:
        match = _KEY_PATTERN.match(line)
        key = match.group(1) if match else None
        if key not in replacements:
            output.append(line)
        elif key not in seen:
            output.append(f"{key}={replacements[key]}")
            seen.add(key)
        # Duplicate target keys are removed so dotenv precedence is deterministic.
    for key, encoded in replacements.items():
        if key not in seen:
            output.append(f"{key}={encoded}")
    content = newline.join(output) + (newline if original.endswith(("\n", "\r")) or output else "")

    temporary_path: Path | None = None
    try:
        fd, name = tempfile.mkstemp(prefix=".haise-env-", suffix=".tmp", dir=path.parent)
        temporary_path = Path(name)
        if os.name != "nt":
            os.fchmod(fd, mode or 0o600)
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_path, path)
        temporary_path = None
        if os.name != "nt":
            os.chmod(path, mode or 0o600)
    except OSError:
        raise ConfigurationWriteError(
            "The project dotenv file could not be updated atomically"
        ) from None
    finally:
        if temporary_path is not None:
            try:
                temporary_path.unlink(missing_ok=True)
            except OSError:
                pass
    return sorted(updates)


def _encode_value(value: str | None) -> str:
    if value is None:
        return ""
    return json.dumps(value, ensure_ascii=True)
