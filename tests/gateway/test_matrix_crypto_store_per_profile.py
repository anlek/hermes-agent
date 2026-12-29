"""Matrix crypto store must be pinned per profile at connect(), not at import.

Under ``gateway.multiplex_profiles`` one process imports
``plugins.platforms.matrix.adapter`` once; the old module-level
``_STORE_DIR``/``_CRYPTO_DB_PATH`` resolved against the root HERMES_HOME at
import time, so every profile's adapter opened the SAME crypto.db and inbound
E2EE failed with "no session found" (#89168). ``connect()`` calls
``_resolve_store_dir()`` inside ``_profile_runtime_scope`` (context-local
HERMES_HOME), so resolving there -- and caching on the instance -- gives each
profile its own store. Exercised via ``_resolve_store_dir`` directly so the
test needs no mautrix install.
"""
import asyncio

from gateway.config import PlatformConfig
from hermes_constants import reset_hermes_home_override, set_hermes_home_override
from plugins.platforms.matrix import adapter as matrix_adapter


def _make_adapter() -> matrix_adapter.MatrixAdapter:
    return matrix_adapter.MatrixAdapter(
        PlatformConfig(
            enabled=True,
            token="syt_test_token",
            extra={"homeserver": "https://matrix.example.org", "user_id": "@bot:example.org"},
        )
    )


def test_store_dir_pinned_to_each_profile_home(tmp_path):
    """Two profiles resolving in one process get two stores, and each
    adapter keeps reporting its own store after the scope is gone."""
    stores = {}
    for profile in ("accountant", "engineering-lead"):
        home = tmp_path / "profiles" / profile
        home.mkdir(parents=True)
        adapter = _make_adapter()
        token = set_hermes_home_override(str(home))
        try:
            adapter._resolve_store_dir().mkdir(parents=True, exist_ok=True)
        finally:
            reset_hermes_home_override(token)
        # Cached on the instance: correct even when read outside the scope.
        path = adapter.get_diagnostics()["e2ee"]["crypto_store_path"]
        assert path.startswith(str(home)), f"store not profile-scoped: {path}"
        assert adapter._store_dir.is_dir()
        stores[profile] = path

    assert stores["accountant"] != stores["engineering-lead"]


import pytest


@pytest.mark.parametrize("move", ("delete", "rename"))
def test_store_dir_and_recovery_key_skip_a_deleted_or_renamed_profile_home(tmp_path, monkeypatch, move):
    """Neither the crypto store nor a recovery-key file under the home recreates it (#155595 U3)."""
    from tests.fixtures.dead_profile_home import dead_named_home

    home = dead_named_home(tmp_path, move)
    monkeypatch.setattr(matrix_adapter, "_recovery_key_output_path", lambda: home / "matrix" / "recovery.key")
    path, reason = matrix_adapter._get_matrix_recovery_key_output_target()
    assert path is None and reason.startswith("unusable: Named profile home does not exist")
    with pytest.raises(FileNotFoundError, match="Named profile home does not exist"):
        matrix_adapter._write_matrix_recovery_key_output_file("key")
    from unittest.mock import patch
    from tests.gateway.test_matrix import _make_fake_mautrix

    adapter = _make_adapter()
    token = set_hermes_home_override(str(home))
    try:
        with patch.dict("sys.modules", _make_fake_mautrix()), \
                pytest.raises(FileNotFoundError, match="Named profile home does not exist"):
            asyncio.run(adapter.connect())  # resolves and creates the store before any network call
    finally:
        reset_hermes_home_override(token)
    assert not home.exists()


@pytest.mark.parametrize("move", ("delete", "rename"))
def test_e2ee_setup_refuses_a_store_under_a_deleted_or_renamed_profile_home(tmp_path, monkeypatch, move):
    """E2EE setup's store dir goes through the boundary: required mode aborts, the home stays gone."""
    import sys
    import types
    from unittest.mock import AsyncMock, MagicMock
    from tests.fixtures.dead_profile_home import dead_named_home

    home = dead_named_home(tmp_path, move)
    adapter = _make_adapter()
    adapter._store_dir = home / "platforms" / "matrix" / "store"
    adapter._encryption, adapter._e2ee_mode = True, "required"
    monkeypatch.setattr(matrix_adapter, "_check_e2ee_deps", lambda: True)
    for name in ("mautrix", "mautrix.crypto", "mautrix.crypto.store", "mautrix.crypto.store.asyncpg",
                 "mautrix.util", "mautrix.util.async_db"):
        monkeypatch.setitem(sys.modules, name, types.SimpleNamespace(
            OlmMachine=object, PgCryptoStore=object, Database=object))
    api = MagicMock(session=MagicMock(close=AsyncMock()))
    assert asyncio.run(adapter._connect_setup_e2ee(MagicMock(), api, MagicMock())) is False
    assert not home.exists()


@pytest.mark.parametrize("where", ("outside", "profiles-root"))
def test_recovery_key_dir_outside_every_named_home_gets_no_elevated_grant(tmp_path, monkeypatch, where):
    """An operator-chosen key path outside every named home stays a plain mkdir: no elevated ACL repair."""
    import hermes_dir_acl
    from pathlib import Path

    granted = []
    monkeypatch.setattr(hermes_dir_acl, "process_is_elevated", lambda: True)
    monkeypatch.setattr(hermes_dir_acl, "_granted", set())
    monkeypatch.setattr(hermes_dir_acl, "grant_user_access", lambda p, **_k: granted.append(Path(p)) or True)
    target = tmp_path / {"outside": "secure", "profiles-root": ".hermes/profiles"}[where] / "matrix-recovery-key.txt"
    target.parent.mkdir(parents=True)
    monkeypatch.setattr(matrix_adapter, "_recovery_key_output_path", lambda: target)
    assert matrix_adapter._get_matrix_recovery_key_output_target() == (target, "")
    assert matrix_adapter._write_matrix_recovery_key_output_file("key") == target
    assert granted == []


@pytest.mark.platforms("posix")
def test_one_client_at_a_time_on_a_store(tmp_path, monkeypatch):
    """A second client's sends leave the first one's next room key unreadable (#102181). Checking for a
    gateway before a one-off connect is not atomic with either start, so the store has its own lock."""
    import fcntl
    from unittest.mock import AsyncMock, MagicMock, patch
    from plugins.platforms.matrix import adapter_crypto
    from tests.gateway.test_matrix import _make_fake_mautrix

    monkeypatch.setattr(adapter_crypto, "_STORE_WAIT_SECONDS", 0)
    monkeypatch.setattr(adapter_crypto, "MissedKeyShares", MagicMock())  # hooks into the real OlmMachine only
    monkeypatch.setattr(matrix_adapter, "_check_e2ee_deps", lambda: True)
    for step in ("_migrate_legacy_crypto_pickle", "_verify_device_keys_on_server", "_verify_or_bootstrap_cross_signing"):
        monkeypatch.setattr(matrix_adapter.MatrixAdapter, step, AsyncMock(return_value=True))

    def adapter_on_store():
        adapter = _make_adapter()
        adapter._store_dir, adapter._encryption, adapter._e2ee_mode = tmp_path, True, "optional"
        return adapter

    async def open_store(adapter):
        api = MagicMock(session=MagicMock(close=AsyncMock()))
        return await adapter._connect_setup_e2ee(MagicMock(device_id=None), api, MagicMock())

    def take_from_another_process():
        """Its own open file, as another process has; None while the store is taken."""
        other = open(tmp_path / "crypto.db.owner.lock", "a+", encoding="utf-8")
        try:
            fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            other.close()
            return None
        return other

    async def scenario():
        first, second = adapter_on_store(), adapter_on_store()
        other = take_from_another_process()
        assert await open_store(first) is False
        assert first._crypto_db is None  # refused before the store was opened, optional mode included
        other.close()
        assert await open_store(first) is True
        assert await open_store(second) is False  # nor beside a client of this process
        assert take_from_another_process() is None
        await first.disconnect()
        assert await open_store(second) is True
        closed = asyncio.Event()
        second._crypto_db.stop = closed.wait
        with pytest.raises(TimeoutError):  # the runner's teardown deadline, with work still on the store
            await asyncio.wait_for(second.disconnect(), timeout=0.05)
        assert take_from_another_process() is None
        closed.set()
        await asyncio.gather(*(asyncio.all_tasks() - {asyncio.current_task()}))
        take_from_another_process().close()

        opened = asyncio.Event()
        opening = MagicMock(start=opened.wait, stop=AsyncMock())
        monkeypatch.setattr(mautrix["mautrix.util.async_db"].Database, "create", lambda *_a, **_k: opening)
        with pytest.raises(TimeoutError):  # the runner's connect deadline, while the store opens
            await asyncio.wait_for(open_store(first), timeout=0.05)
        closing = asyncio.ensure_future(first.disconnect())
        await asyncio.wait([closing], timeout=0.05)
        assert take_from_another_process() is None
        opened.set()
        await closing
        opening.stop.assert_awaited_once()
        take_from_another_process().close()

    mautrix = _make_fake_mautrix()
    with patch.dict("sys.modules", mautrix):
        asyncio.run(scenario())
