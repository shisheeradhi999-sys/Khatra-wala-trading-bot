"""Windows account-bound storage and single-writer refresh for a dedicated J7 login."""

from __future__ import annotations

import ctypes
import json
import os
import re
import time
from collections.abc import Iterator
from contextlib import contextmanager
from ctypes import wintypes
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from tempfile import NamedTemporaryFile

import httpx

SESSION_PATH = Path(__file__).resolve().parents[2] / ".runtime" / "j7-session.dpapi"
REFRESH_URL = "https://core.j7tracker.io/api/auth/refresh"
REFRESH_COOKIE = "__Host-j7_rt"
REFRESH_MARGIN = 600
_COOKIE = re.compile(r"[A-Za-z0-9._~-]{16,8192}\Z")
_JWT = re.compile(r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\Z")


class J7SessionError(RuntimeError):
    """Safe diagnostic label, with no upstream response or credentials."""


class J7RetryLater(J7SessionError):
    pass


@dataclass(frozen=True, repr=False)
class J7Session:
    refresh: str
    access: str = ""
    expires_at: int = 0
    refresh_pending: bool = False


class _DataBlob(ctypes.Structure):
    _fields_ = [("size", wintypes.DWORD), ("data", ctypes.POINTER(ctypes.c_ubyte))]


def _dpapi(value: bytes, *, protect: bool) -> bytes:
    if os.name != "nt":
        raise J7SessionError("windows_credential_store_required")
    library = ctypes.WinDLL("crypt32", use_last_error=True)
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    local_free = kernel.LocalFree
    local_free.argtypes = [wintypes.HLOCAL]
    local_free.restype = wintypes.HLOCAL
    update = library.CryptProtectData if protect else library.CryptUnprotectData
    update.argtypes = [
        ctypes.POINTER(_DataBlob),
        ctypes.c_void_p,
        ctypes.c_void_p,
        ctypes.c_void_p,
        ctypes.c_void_p,
        wintypes.DWORD,
        ctypes.POINTER(_DataBlob),
    ]
    update.restype = wintypes.BOOL
    buffer = (ctypes.c_ubyte * len(value)).from_buffer_copy(value)
    original = _DataBlob(len(value), buffer)
    output = _DataBlob()
    try:
        # Current-user scope and CRYPTPROTECT_UI_FORBIDDEN.
        if not update(ctypes.byref(original), None, None, None, None, 1, ctypes.byref(output)):
            raise J7SessionError("windows_credential_store_error")
        return ctypes.string_at(output.data, output.size)
    finally:
        ctypes.memset(buffer, 0, len(value))
        if output.data:
            ctypes.memset(output.data, 0, output.size)
            local_free(ctypes.cast(output.data, ctypes.c_void_p))


class J7SessionStore:
    def __init__(self, path: Path = SESSION_PATH) -> None:
        self.path = path

    def load(self) -> J7Session:
        try:
            if self.path.is_symlink() or self.path.stat().st_size > 65_536:
                raise J7SessionError("invalid_session_file")
            return _validate(J7Session(**json.loads(_dpapi(self.path.read_bytes(), protect=False))))
        except J7SessionError:
            raise
        except (ValueError, TypeError, OSError):
            raise J7SessionError("j7_session_unreadable") from None

    def save(self, state: J7Session) -> None:
        encrypted = _dpapi(json.dumps(asdict(_validate(state))).encode(), protect=True)
        temp_path: Path | None = None
        try:
            self.path.parent.mkdir(exist_ok=True, parents=True)
            with NamedTemporaryFile(
                "wb", prefix=".j7-session-", dir=self.path.parent, delete=False
            ) as temp:
                temp_path = Path(temp.name)
                temp.write(encrypted)
                temp.flush()
                os.fsync(temp.fileno())
            os.replace(temp_path, self.path)
        except OSError:
            raise J7SessionError("j7_session_save_failed") from None
        finally:
            if temp_path:
                temp_path.unlink(missing_ok=True)

    @contextmanager
    def rotation_lock(self) -> Iterator[None]:
        if os.name != "nt":
            raise J7SessionError("windows_credential_store_required")
        import msvcrt

        try:
            lock = self.path.with_suffix(".lock").open("a+b")
        except OSError:
            raise J7SessionError("j7_session_lock_unavailable") from None
        with lock:
            lock.seek(0)
            try:
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError:
                raise J7RetryLater("j7_session_rotation_in_progress") from None
            try:
                yield
            finally:
                lock.seek(0)
                msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)


def _validate(state: J7Session) -> J7Session:
    if (
        not isinstance(state.refresh, str)
        or not _COOKIE.fullmatch(state.refresh)
        or not isinstance(state.access, str)
        or len(state.access) > 8192
        or (state.access and not _JWT.fullmatch(state.access))
        or type(state.expires_at) is not int
        or type(state.refresh_pending) is not bool
    ):
        raise J7SessionError("invalid_j7_session_format")
    return state


async def refresh_j7_session(client: httpx.AsyncClient, store: J7SessionStore) -> J7Session:
    with store.rotation_lock():
        return await _rotate_j7_session(client, store)


async def _rotate_j7_session(client: httpx.AsyncClient, store: J7SessionStore) -> J7Session:
    state = store.load()
    if state.refresh_pending:
        raise J7SessionError("refresh_outcome_uncertain_new_session_required")
    # Record intent before making the one-use request. A process interruption after
    # transmission must never replay a token the provider might have just rotated.
    store.save(replace(state, refresh_pending=True))
    try:
        response = await client.post(
            REFRESH_URL,
            headers={
                "Origin": "https://j7tracker.io",
                "X-J7-Auth": "1",
                "Cookie": f"{REFRESH_COOKIE}={state.refresh}",
            },
            follow_redirects=False,
        )
    except httpx.RequestError:
        raise J7SessionError("refresh_outcome_uncertain_new_session_required") from None
    if response.status_code in {429, 503}:
        store.save(state)
        raise J7RetryLater("j7_refresh_temporarily_unavailable")
    if response.status_code in {401, 403}:
        raise J7SessionError("j7_refresh_rejected_new_session_required")
    if response.status_code != 200:
        raise J7SessionError("refresh_outcome_uncertain_new_session_required")
    try:
        body = response.json()
        fresh_cookie = response.cookies.get(REFRESH_COOKIE)
        expires_at = body.get("expiresAt")
        if (
            body.get("success") is not True
            or not fresh_cookie
            or fresh_cookie == state.refresh
            or type(expires_at) is not int
            or expires_at <= time.time() * 1000
        ):
            raise ValueError
        fresh = _validate(J7Session(fresh_cookie, body["token"], expires_at))
        if not fresh.access:
            raise ValueError
    except (AttributeError, KeyError, ValueError, httpx.CookieConflict, J7SessionError):
        raise J7SessionError("refresh_response_invalid_new_session_required") from None
    store.save(fresh)
    return fresh
