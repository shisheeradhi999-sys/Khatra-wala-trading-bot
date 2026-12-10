"""Configure a dedicated J7Tracker session through a hidden local prompt."""

from __future__ import annotations

import argparse
import asyncio
import getpass
import os
import re
import sys
import warnings
from pathlib import Path

import httpx

from haise_hunter.j7_session import J7Session, J7SessionError, J7SessionStore, refresh_j7_session
from haise_hunter.secure_config import ConfigurationWriteError, atomic_update_env_file

TOKEN_KEY = "J7TRACKER_ACCESS_TOKEN"
HANDLES_KEY = "J7TRACKER_WATCHED_HANDLES"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--access-only",
        action="store_true",
        help="Use a short-lived access JWT without automatic renewal.",
    )
    options = parser.parse_args()
    if not sys.stdin.isatty():
        raise SystemExit("Run this tool in an interactive local terminal.")
    if any(os.environ.get(key) for key in (TOKEN_KEY, HANDLES_KEY)):
        raise SystemExit("Remove the existing process environment overrides before saving.")
    handles = list(
        dict.fromkeys(
            item.strip().lstrip("@").lower()
            for item in input("Watched public handles, comma-separated: ").split(",")
            if item.strip()
        )
    )
    if (
        not handles
        or len(handles) > 20
        or any(not re.fullmatch(r"[a-z0-9_.-]{1,64}", handle) for handle in handles)
    ):
        raise SystemExit("Enter 1–20 public handles.")
    store = J7SessionStore()
    if store.path.exists():
        raise SystemExit(
            "A dedicated session is already saved. Keep it until the worker is stopped."
        )
    prompt = (
        "J7Tracker access JWT: "
        if options.access_only
        else "Dedicated J7Tracker refresh cookie value (close its browser session first): "
    )
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            token = getpass.getpass(prompt).strip()
        if options.access_only:
            if len(token) > 8192 or not re.fullmatch(
                r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+", token
            ):
                raise SystemExit("Expected an access JWT with three parts.")
        else:
            store.save(J7Session(refresh=token))
            asyncio.run(validate_dedicated_session(store))
        atomic_update_env_file(
            Path(__file__).resolve().parents[1] / ".env",
            {TOKEN_KEY: token if options.access_only else None, HANDLES_KEY: ",".join(handles)},
        )
    except getpass.GetPassWarning:
        raise SystemExit("The terminal cannot provide a hidden prompt.") from None
    except (ConfigurationWriteError, J7SessionError) as exc:
        raise SystemExit(str(exc)) from None
    print("Saved feed settings locally. Load them with the next graceful restart.")


async def validate_dedicated_session(store: J7SessionStore) -> None:
    async with httpx.AsyncClient(timeout=12, trust_env=False) as client:
        await refresh_j7_session(client, store)
    print("J7Tracker accepted the dedicated session and Windows stored the rotated credential.")


if __name__ == "__main__":
    main()
