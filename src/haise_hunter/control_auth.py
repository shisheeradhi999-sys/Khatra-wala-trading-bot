from __future__ import annotations

import hmac
from pathlib import Path

from dotenv import dotenv_values
from pydantic import SecretStr


class ControlTokenResolver:
    """Keep the process token stable unless its configured .env value is rotated."""

    def __init__(self, env_file: Path) -> None:
        self.env_file = env_file
        self._last_file_token = self._read_file_token()
        self._file_override_active = False
        self._file_override: str | None = None

    def resolve(self, configured_token: SecretStr | None) -> str | None:
        current_file_token = self._read_file_token()
        if current_file_token != self._last_file_token:
            self._last_file_token = current_file_token
            self._file_override_active = True
            self._file_override = current_file_token
        if self._file_override_active:
            return self._file_override
        if configured_token is None:
            return None
        value = configured_token.get_secret_value().strip()
        return value or None

    def diagnostics(self, configured_token: SecretStr | None) -> dict[str, bool | None]:
        """Return safe token-configuration comparisons without exposing either value."""
        file_token = self._read_file_token()
        effective_token = self.resolve(configured_token)
        loaded_token = (
            configured_token.get_secret_value().strip() if configured_token is not None else None
        )
        return {
            "configured": bool(effective_token),
            "dotenv_configured": bool(file_token),
            "loaded_setting_matches_dotenv": self._matches(loaded_token, file_token),
            "effective_token_matches_dotenv": self._matches(effective_token, file_token),
        }

    def _read_file_token(self) -> str | None:
        try:
            values = dotenv_values(self.env_file, encoding="utf-8", interpolate=False)
        except (OSError, UnicodeError):
            return None
        value = values.get("API_CONTROL_TOKEN")
        if not isinstance(value, str):
            return None
        value = value.strip()
        return value or None

    @staticmethod
    def _matches(left: str | None, right: str | None) -> bool | None:
        if not left or not right:
            return None
        return hmac.compare_digest(left, right)
