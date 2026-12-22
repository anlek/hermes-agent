"""Matrix E2EE crypto store: the one-client lock, and the state-store shim handed to mautrix's OlmMachine."""

from __future__ import annotations

import asyncio
import logging
import time
from contextlib import suppress
from pathlib import Path
from typing import IO, Any

logger = logging.getLogger(__name__)

# A one-off sender holds a store for seconds; the gateway's own connect deadline is 30 s.
_STORE_WAIT_SECONDS = 10.0
_owned_stores: dict[Path, tuple[IO, Any]] = {}  # lock path -> (locked handle, owning adapter)


def _try_lock(path: Path) -> IO | None:
    from gateway.status import _try_acquire_file_lock
    handle = open(path, "a+", encoding="utf-8")
    if _try_acquire_file_lock(handle):
        return handle
    handle.close()
    return None


async def own_crypto_store(db_path: Path, owner: Any) -> bool:
    """Make this process the only one with a client on ``db_path``; False when another keeps it.

    mautrix never re-reads the Olm ratchets it caches, so sends by a second client leave the first
    one's next room key unreadable (#102181). The lock is the kernel's: it ends with its holder, and
    it sits beside the store, so a different ``HOME`` cannot miss it. Adapters of one process share
    it, so a reconnect is never locked out by a predecessor dropped without ``disconnect()``."""
    path, deadline = db_path.with_name(f"{db_path.name}.owner.lock"), time.monotonic() + _STORE_WAIT_SECONDS
    while (handle := _owned_stores[path][0] if path in _owned_stores else _try_lock(path)) is None:
        if time.monotonic() >= deadline:
            return False
        await asyncio.sleep(0.2)
    _owned_stores[path] = (handle, owner)
    return True


def release_crypto_store(owner: Any) -> None:
    for path, (handle, holder) in list(_owned_stores.items()):
        if holder is owner:
            del _owned_stores[path]
            handle.close()


class _CryptoStateStore:
    """Olm state store with homeserver fallback for cold encryption caches.

    Missing encryption state means plaintext only after an authoritative M_NOT_FOUND;
    transport or permission failures must never downgrade encrypted delivery.
    """

    def __init__(self, client_state_store: Any, joined_rooms: set, client=None):
        self._ss = client_state_store
        self._joined_rooms = joined_rooms
        self._client = client
        # MemoryStateStore has no set_encryption_info, so cache homeserver answers here.
        self._enc_info_cache: dict = {}

    async def is_encrypted(self, room_id: str) -> bool:
        return (await self.get_encryption_info(room_id)) is not None

    async def get_encryption_info(self, room_id: str):
        info = await self._ss.get_encryption_info(room_id) if hasattr(self._ss, "get_encryption_info") else None
        if info is not None:
            return info
        if room_id in self._enc_info_cache:
            return self._enc_info_cache[room_id]
        if self._client is None:
            raise RuntimeError("Room encryption state is unavailable")
        try:
            from mautrix.types import EventType as _ET, RoomEncryptionStateEventContent as _Enc, RoomID as _RID
            raw = await self._client.get_state_event(_RID(room_id), _ET.ROOM_ENCRYPTION)
        except Exception as exc:
            from mautrix.errors import MNotFound
            if isinstance(exc, MNotFound):
                return None
            raise
        if not raw:
            raise RuntimeError("Invalid room encryption state")
        content = raw if isinstance(raw, _Enc) else _Enc.deserialize(
            raw.serialize() if hasattr(raw, "serialize") else raw)
        if hasattr(self._ss, "set_encryption_info"):
            with suppress(Exception):
                await self._ss.set_encryption_info(_RID(room_id), content)
        self._enc_info_cache[room_id] = content
        return content

    async def find_shared_rooms(self, user_id: str) -> list:
        return list(self._joined_rooms)  # all joined rooms: correct for a single-user bot
